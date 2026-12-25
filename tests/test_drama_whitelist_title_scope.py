"""追剧大名单白名单「标题域」匹配加固测试。

背景：大名单词条由榜单批量生成，季数后缀剥离会产生「重生」「潜伏」这类
本身是常用词的 2 字短标题；若对整条 caption（含简介正文）做子串匹配，
简介里出现该词就会误中完全不相关的剧（真实案例：师兄啊师兄 的简介
"意外重生在封神大战之前" 命中名单词条「重生」被误转发）。

加固后：大名单词条只在标题域（头部标题/集数行 + #标签）匹配；
用户自定义的全局/频道白名单关键词保持全文匹配不变。
"""

import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from test_telegram_monitor_reconnect import _install_telegram_monitor_import_stubs

_install_telegram_monitor_import_stubs()

import telegram_monitor


CAPTION_TV_TITLE = (
    "📺 此刻的生活 (2026) S01E30 4K WEB-DL\n"
    "🌟 评分：6.7\n"
    "📽 类型：剧情\n"
    "📖 简介：一段关于重生的故事。"
)


# 真实案例：115网盘资源收藏频道 msg 44510（师兄啊师兄 S01E164）
CAPTION_SHIXIONG = (
    "[剧集·115] 师兄啊师兄 (2023)\n"
    "S01E164 4K YOUKU WEB-DL HQ AAC2.0 内嵌简中字幕[WF]\n"
    "简介:身患绝症的年轻人李长寿，意外重生在封神大战之前的上古时代，"
    "成了一个炼气士。为了修得长生不老且能在残酷...\n"
    "分享:山间挽风\n"
    "TMDB: 218642\n"
    "大小:2.65GB\n"
    "字幕:内嵌简中\n"
    "直达链接\n"
    "标签:#师兄啊师兄 #喜剧 #动画 #Sci_Fi&Fantasy #动作冒险\n"
    "━━━━━━━━━━━━━━\n"
    "🎬 GVS 影视 API 商城\n"
    "腾讯视频 · 优酷 · 红果短剧\n"
    "👉 进入商城"
)

CAPTION_ZHONGSHENG = (
    "[剧集·115] 重生 (2020)\n"
    "S01E05 4K YOUKU WEB-DL 内嵌简中\n"
    "简介:刑警秦驰在枪案中幸存，失忆后重新追查真相...\n"
    "标签:#重生 #悬疑"
)

# 真实案例 2026-12-03：MP 榜单 caption 头部是元数据行（🍿 豆瓣:… /
# 📺 TMDB:…），旧正则只认「简介」边界，这些行全部计入标题域；名单里
# 榜单电影《DB》的超短词条「DB」子串命中任意消息的「TMDB」字样，
# 导致日名单整体失效。此处消息标题与 DB 无关，只有元数据行含 TMDB。
CAPTION_MP_RANK = (
    "[电影·MP] 黑暗之城 (2010)\n"
    "🍿 豆瓣: 6.5\n"
    "📺 TMDB: 12345\n"
    "简介:这是一段与 DB 无关的剧情介绍……\n"
    "标签:#电影"
)


class ExtractTitleMatchScopeTestCase(unittest.TestCase):
    def test_tv_emoji_title_does_not_include_following_metadata(self):
        scope = telegram_monitor.extract_title_match_scope(CAPTION_TV_TITLE)
        self.assertIn("此刻的生活", scope)
        self.assertNotIn("评分", scope)
        self.assertNotIn("剧情", scope)
        self.assertNotIn("重生", scope)

    def test_tv_emoji_metadata_still_ends_title_scope(self):
        for line in ("📺 TMDB: 12345", "📺\ufe0f IMDb: tt12345", "📺 豆瓣：8.5", "📺"):
            with self.subTest(line=line):
                scope = telegram_monitor.extract_title_match_scope(f"{line}\n正文提到重生\n#喜剧")
                self.assertEqual(scope, "#喜剧")
        scope = telegram_monitor.extract_title_match_scope("另一部剧\n📺 TMDB: 12345\n简介：重生")
        self.assertEqual(scope, "另一部剧")

    def test_scope_contains_title_line_and_hashtags(self):
        scope = telegram_monitor.extract_title_match_scope(CAPTION_SHIXIONG)
        self.assertIn("师兄啊师兄 (2023)", scope)
        self.assertIn("S01E164", scope)
        self.assertIn("#喜剧", scope)

    def test_scope_excludes_synopsis_body(self):
        scope = telegram_monitor.extract_title_match_scope(CAPTION_SHIXIONG)
        # 简介里的「重生」「封神」「炼气士」不得进入标题域
        self.assertNotIn("重生在封神", scope)
        self.assertNotIn("炼气士", scope)
        self.assertNotIn("商城", scope)

    def test_empty_text(self):
        self.assertEqual(telegram_monitor.extract_title_match_scope(None), "")
        self.assertEqual(telegram_monitor.extract_title_match_scope(""), "")

    def test_metadata_lines_cut_title_scope(self):
        """emoji/TMDB/豆瓣/IMDb 开头的元数据行是正文边界，标题域只剩标题行。"""
        scope = telegram_monitor.extract_title_match_scope(CAPTION_MP_RANK)
        self.assertIn("黑暗之城 (2010)", scope)
        self.assertNotIn("TMDB", scope)
        self.assertNotIn("豆瓣", scope)
        allowed, drama_hit, missed = telegram_monitor._evaluate_channel_whitelists(
            CAPTION_MP_RANK, [], [], ["DB"],
        )
        self.assertFalse(allowed)
        self.assertFalse(drama_hit)
        self.assertEqual(missed, "tv")


class DramaWhitelistTitleScopeTestCase(unittest.TestCase):
    """_evaluate_channel_whitelists：大名单词条仅标题域匹配。"""

    def test_tv_emoji_title_matches_without_hashtags(self):
        for caption in (CAPTION_TV_TITLE, "\n  📺\ufe0f此刻的生活（2026）全剧合集"):
            with self.subTest(caption=caption):
                result = telegram_monitor._evaluate_channel_whitelists(
                    caption, [], [], ["此刻的生活"],
                )
                self.assertEqual(result, (True, True, ""))

    def test_short_term_in_synopsis_does_not_match(self):
        """核心回归：名单词条「重生」不得命中师兄啊师兄简介里的"重生"。"""
        allowed, drama_hit, missed = telegram_monitor._evaluate_channel_whitelists(
            CAPTION_SHIXIONG, [], [], ["重生"],
        )
        self.assertFalse(allowed)
        self.assertFalse(drama_hit)
        self.assertEqual(missed, "tv")

    def test_term_in_title_line_matches(self):
        allowed, drama_hit, missed = telegram_monitor._evaluate_channel_whitelists(
            CAPTION_SHIXIONG, [], [], ["师兄啊师兄"],
        )
        self.assertTrue(allowed)
        self.assertTrue(drama_hit)
        self.assertEqual(missed, "")

    def test_term_in_hashtag_matches(self):
        """词条只出现在 #标签 里也算标题域命中。"""
        caption = "今日更新若干资源\n简介:这里提到了潜伏二字\n标签:#潜伏 #谍战"
        allowed, drama_hit, _ = telegram_monitor._evaluate_channel_whitelists(
            caption, [], [], ["潜伏"],
        )
        self.assertTrue(allowed)
        self.assertTrue(drama_hit)

    def test_real_title_matches_own_message(self):
        allowed, drama_hit, _ = telegram_monitor._evaluate_channel_whitelists(
            CAPTION_ZHONGSHENG, [], [], ["重生"],
        )
        self.assertTrue(allowed)
        self.assertTrue(drama_hit)

    def test_user_keywords_still_full_text(self):
        """用户自定义关键词（全局/频道白名单）保持全文匹配：简介里的词也能中。"""
        allowed, _, missed = telegram_monitor._evaluate_channel_whitelists(
            CAPTION_SHIXIONG, [], ["重生"], [],
        )
        self.assertTrue(allowed)
        self.assertEqual(missed, "")

    def test_union_semantics_user_or_drama(self):
        """合并语义：自定义关键词与大名单任一命中即放行。"""
        allowed, drama_hit, _ = telegram_monitor._evaluate_channel_whitelists(
            CAPTION_SHIXIONG, [], ["不存在的词"], ["师兄啊师兄"],
        )
        self.assertTrue(allowed)
        self.assertTrue(drama_hit)

    def test_all_empty_passes(self):
        allowed, drama_hit, missed = telegram_monitor._evaluate_channel_whitelists(
            CAPTION_SHIXIONG, [], [], [],
        )
        self.assertTrue(allowed)
        self.assertFalse(drama_hit)
        self.assertEqual(missed, "")

    def test_channel_whitelist_gate_unchanged(self):
        allowed, _, missed = telegram_monitor._evaluate_channel_whitelists(
            CAPTION_SHIXIONG, ["不命中"], [], ["师兄啊师兄"],
        )
        self.assertFalse(allowed)
        self.assertEqual(missed, "channel")


class StartupScanPrefilterTestCase(unittest.TestCase):
    """启动回溯扫描：大名单词条同样只走标题域。"""

    def test_startup_scan_accepts_tv_title_but_not_tmdb_metadata(self):
        title = SimpleNamespace(message=CAPTION_TV_TITLE)
        metadata = SimpleNamespace(message="📺 TMDB: 12345")
        client = SimpleNamespace(get_messages=AsyncMock(return_value=[title, metadata]))
        with patch.multiple(
            telegram_monitor,
            client=client,
            current_config={"restricted_channels": [{"channel_id": 123}]},
            load_channel_filters=lambda: {},
            _drama_whitelist_terms=lambda rule: ["此刻的生活", "DB"],
            new_message_handler=AsyncMock(),
        ):
            asyncio.run(telegram_monitor._startup_scan_tv_whitelist(limit=2))
            handler = telegram_monitor.new_message_handler
            handler.assert_awaited_once()
            self.assertIs(handler.await_args.args[0].message, title)
            self.assertTrue(handler.await_args.kwargs["backfill"])

    def test_scan_prefilter_logic(self):
        text = CAPTION_SHIXIONG
        text_lower = text.lower()
        user_hit = telegram_monitor.match_keyword("重生", text, text_lower)
        self.assertTrue(user_hit)  # 全文能中（用户关键词路径）
        scope = telegram_monitor.extract_title_match_scope(text)
        scope_lower = scope.lower()
        drama_hit = telegram_monitor.match_keyword("重生", scope, scope_lower)
        self.assertFalse(drama_hit)  # 标题域不中（大名单路径）


    def test_empty_drama_library_fails_closed_when_required(self):
        """回归：开启追剧大名单但名单被清空时，不得 fail-open 放行全频道消息。"""
        allowed, drama_hit, missed = telegram_monitor._evaluate_channel_whitelists(
            "猛攻 (2026) 2160p REMUX",
            [],
            [],
            [],
            require_drama_library=True,
        )
        self.assertFalse(allowed)
        self.assertFalse(drama_hit)
        self.assertEqual(missed, "tv")

        # 未开启追剧大名单且无任何白名单时，保持原行为放行
        allowed_off, _, _ = telegram_monitor._evaluate_channel_whitelists(
            "猛攻 (2026) 2160p REMUX",
            [],
            [],
            [],
            require_drama_library=False,
        )
        self.assertTrue(allowed_off)

    def test_drama_library_match_terms_ignores_single_char_titles(self):
        from app import drama_library

        data = {
            "items": [
                {"title": "挖", "aliases": ["X"], "status": "ongoing"},
                {"title": "新聊斋", "aliases": ["聊斋"], "status": "ongoing"},
            ]
        }
        terms = drama_library.match_terms(data)
        self.assertNotIn("挖", terms)
        self.assertNotIn("X", terms)
        self.assertEqual(terms, ["新聊斋", "聊斋"])


if __name__ == "__main__":
    unittest.main()

