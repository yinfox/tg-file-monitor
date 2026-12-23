import unittest

from scripts.update_drama_calendar_env import (
    _classify_douban_subject_short_drama,
    _extract_calendar_title_states_with_short_drama_skips,
    _prune_douban_verified_short_drama_titles,
    _remove_short_drama_titles_with_online_verify,
    _remove_titles_by_normalized_match,
    extract_calendar_title_states,
)


class DramaCalendarShortDramaFilterTestCase(unittest.TestCase):
    def test_extract_calendar_title_states_skips_short_drama_sections(self):
        text = """
网络短剧追更日历
《短剧甲》上线
《短剧乙》开播
网络剧追更日历
《长剧甲》上线
网络电影追更日历
《电影甲》开播
        """.strip()

        titles, target_lines, title_states = extract_calendar_title_states(
            text=text,
            include_keywords=["上线", "开播"],
            post_date=None,
            finish_keywords=["完结", "收官", "大结局"],
            finish_exclude_keywords=["未完结"],
        )

        self.assertIn("长剧甲", titles)
        self.assertIn("电影甲", titles)
        self.assertNotIn("短剧甲", titles)
        self.assertNotIn("短剧乙", titles)
        self.assertIn("长剧甲", title_states)
        self.assertIn("电影甲", title_states)
        self.assertNotIn("短剧甲", title_states)
        self.assertNotIn("短剧乙", title_states)
        joined_lines = "\n".join(target_lines)
        self.assertNotIn("短剧甲", joined_lines)
        self.assertNotIn("短剧乙", joined_lines)

    def test_extract_calendar_title_states_skips_inline_short_drama_line(self):
        text = "网络短剧追更日历：《短剧丙》上线\n《长剧乙》上线"

        titles, _target_lines, _title_states = extract_calendar_title_states(
            text=text,
            include_keywords=["上线", "开播"],
            post_date=None,
            finish_keywords=["完结", "收官", "大结局"],
            finish_exclude_keywords=["未完结"],
        )

        self.assertIn("长剧乙", titles)
        self.assertNotIn("短剧丙", titles)

    def test_extract_calendar_title_states_includes_long_drama_update_lines(self):
        text = """
追剧日历
【电视剧更新概述】5部长剧更新
《长剧丙》更新至11-12集
【网络短剧追更日历】6部短剧更新
《短剧丁》更新至9-10集
        """.strip()

        titles, target_lines, title_states = extract_calendar_title_states(
            text=text,
            include_keywords=["上线", "开播"],
            post_date=None,
            finish_keywords=["完结", "收官", "大结局"],
            finish_exclude_keywords=["未完结"],
        )

        self.assertIn("长剧丙", titles)
        self.assertIn("长剧丙", title_states)
        self.assertNotIn("短剧丁", titles)
        self.assertNotIn("短剧丁", title_states)
        joined_lines = "\n".join(target_lines)
        self.assertIn("长剧丙", joined_lines)
        self.assertNotIn("短剧丁", joined_lines)

    def test_extract_calendar_title_states_skips_hot_short_drama_update_section(self):
        text = """
【今日追剧简述】长剧更新
《长剧丁》更新至7-8集
热播短剧更新情况：三大视频平台共有5部更新
鹅厂&桃厂&裤厂：
《贵人多旺事》 鹅厂更新至7-8集/共26集 卢洋洋、潘毅鸿
《浣纱录》 鹅厂更新至13-14集/共24集 蒙恩、胡丹丹
《谜案拼图》 鹅厂更新至19-20集/共34集 金贤正、袁梓铭、曹子涵
【待播&待定档的新剧整理】8部新剧待播和待定档
宋威龙、张婧仪主演的都市剧《野狗骨头》7月5日湖南卫视开播
        """.strip()

        titles, target_lines, title_states = extract_calendar_title_states(
            text=text,
            include_keywords=["上线", "开播"],
            post_date=None,
            finish_keywords=["完结", "收官", "大结局"],
            finish_exclude_keywords=["未完结"],
        )

        self.assertIn("长剧丁", titles)
        self.assertIn("野狗骨头", titles)
        self.assertNotIn("贵人多旺事", titles)
        self.assertNotIn("浣纱录", titles)
        self.assertNotIn("谜案拼图", titles)
        self.assertNotIn("贵人多旺事", title_states)
        joined_lines = "\n".join(target_lines)
        self.assertIn("长剧丁", joined_lines)
        self.assertIn("野狗骨头", joined_lines)
        self.assertNotIn("贵人多旺事", joined_lines)
        self.assertNotIn("浣纱录", joined_lines)

    def test_extract_calendar_title_states_handles_collapsed_article_sections(self):
        text = (
            "【今日追剧简述】10部长剧和4部短剧更新，5部新剧待播待定档 "
            "《灿如繁星》 桃厂更新至7-8集/共32集 "
            "《京城奇探》 鹅厂更新至5-6集/共36集 "
            "【热播短剧更新情况】三大视频平台共有4部更新 "
            "《春花宴》 鹅厂更新至7-8集/共27集 "
            "《贵人多旺事》 鹅厂更新至11-12集/共26集 "
            "【待播&待定档的新剧整理】5部新剧待播和待定档 "
            "张桐、何雨虹主演的电视剧《九个弹孔》7月8日央八开播"
        )

        titles, target_lines, title_states, short_drama_titles = _extract_calendar_title_states_with_short_drama_skips(
            text=text,
            include_keywords=["上线", "开播"],
            post_date=None,
            finish_keywords=["完结", "收官", "大结局"],
            finish_exclude_keywords=["未完结"],
        )

        self.assertIn("灿如繁星", titles)
        self.assertIn("京城奇探", titles)
        self.assertIn("九个弹孔", titles)
        self.assertNotIn("春花宴", titles)
        self.assertNotIn("贵人多旺事", titles)
        self.assertIn("灿如繁星", title_states)
        self.assertNotIn("春花宴", title_states)
        self.assertNotIn("灿如繁星", short_drama_titles)
        self.assertIn("春花宴", short_drama_titles)
        joined_lines = "\n".join(target_lines)
        self.assertIn("灿如繁星", joined_lines)
        self.assertNotIn("春花宴", joined_lines)

    def test_extract_calendar_title_states_does_not_treat_summary_as_short_drama_section(self):
        text = """
【今日追剧简述】 10部长剧和4部短剧更新，5部新剧待播待定档
《灿如繁星》 桃厂更新至7-8集/共32集
【热播短剧更新情况】三大视频平台共有4部更新
《春花宴》 鹅厂更新至7-8集/共27集
【待播&待定档的新剧整理】5部新剧待播和待定档
张桐、何雨虹主演的电视剧《九个弹孔》7月8日央八开播
        """.strip()

        titles, target_lines, title_states, short_drama_titles = _extract_calendar_title_states_with_short_drama_skips(
            text=text,
            include_keywords=["上线", "开播"],
            post_date=None,
            finish_keywords=["完结", "收官", "大结局"],
            finish_exclude_keywords=["未完结"],
        )

        self.assertIn("灿如繁星", titles)
        self.assertIn("九个弹孔", titles)
        self.assertNotIn("春花宴", titles)
        self.assertIn("灿如繁星", title_states)
        self.assertNotIn("灿如繁星", short_drama_titles)
        self.assertIn("春花宴", short_drama_titles)
        joined_lines = "\n".join(target_lines)
        self.assertIn("灿如繁星", joined_lines)
        self.assertNotIn("春花宴", joined_lines)

    def test_remove_titles_by_normalized_match_cleans_short_drama_residue(self):
        kept, removed = _remove_titles_by_normalized_match(
            ["蜜语记", "贵人多旺事", "浣纱录", "长剧甲"],
            ["贵人多旺事", "浣纱录"],
        )

        self.assertEqual(kept, ["蜜语记", "长剧甲"])
        self.assertEqual(removed, ["贵人多旺事", "浣纱录"])

    def test_douban_short_drama_classification_uses_duration_and_markers(self):
        decision, reason = _classify_douban_subject_short_drama(
            {
                "title": "灿如繁星",
                "genres": ["剧情", "运动"],
                "durations": ["40分钟"],
                "episodes_count": 32,
            },
            "灿如繁星",
        )
        self.assertIs(decision, False)
        self.assertIn("40", reason)

        decision, reason = _classify_douban_subject_short_drama(
            {
                "title": "贵人多旺事",
                "genres": ["爱情", "古装"],
                "durations": ["15分钟"],
                "episodes_count": 26,
            },
            "贵人多旺事",
        )
        self.assertIs(decision, True)
        self.assertIn("15", reason)

        decision, reason = _classify_douban_subject_short_drama(
            {
                "title": "春花宴(短剧版)",
                "genres": ["爱情", "短片"],
                "durations": ["9分钟"],
                "episodes_count": 30,
            },
            "春花宴",
        )
        self.assertIs(decision, True)
        self.assertIn("短剧", reason)

    def test_short_drama_removal_online_verify_protects_long_drama(self):
        def verifier(title):
            if title == "灿如繁星":
                return False, "豆瓣单集片长 40 分钟"
            if title == "贵人多旺事":
                return True, "豆瓣单集片长 15 分钟"
            return None, "豆瓣信息不足"

        kept, removed, protected, confirmed = _remove_short_drama_titles_with_online_verify(
            ["灿如繁星", "贵人多旺事", "冰淇淋的夏天", "长剧甲"],
            ["灿如繁星", "贵人多旺事", "冰淇淋的夏天"],
            verifier=verifier,
        )

        self.assertEqual(kept, ["灿如繁星", "长剧甲"])
        self.assertEqual(removed, ["贵人多旺事", "冰淇淋的夏天"])
        self.assertEqual(protected, [("灿如繁星", "豆瓣单集片长 40 分钟")])
        self.assertEqual(confirmed, [("贵人多旺事", "豆瓣单集片长 15 分钟")])

    def test_final_douban_short_drama_prune_removes_titles_not_marked_by_calendar(self):
        def verifier(title):
            if title == "京城奇探":
                return True, "豆瓣单集片长 20 分钟"
            if title == "灿如繁星":
                return False, "豆瓣单集片长 40 分钟"
            return None, "豆瓣信息不足"

        kept, removed, protected = _prune_douban_verified_short_drama_titles(
            ["灿如繁星", "京城奇探", "未知剧"],
            verifier=verifier,
            max_workers=1,
        )

        self.assertEqual(kept, ["灿如繁星", "未知剧"])
        self.assertEqual(removed, [("京城奇探", "豆瓣单集片长 20 分钟")])
        self.assertEqual(protected, [("灿如繁星", "豆瓣单集片长 40 分钟")])

    def test_final_douban_short_drama_prune_prioritizes_current_source_titles(self):
        checked = []

        def verifier(title):
            checked.append(title)
            if title == "逆时追捕":
                return True, "豆瓣单集片长 15 分钟"
            return None, "豆瓣信息不足"

        historical_titles = [f"历史剧{i}" for i in range(1, 20)]
        kept, removed, protected = _prune_douban_verified_short_drama_titles(
            historical_titles + ["逆时追捕"],
            verifier=verifier,
            priority_titles=["逆时追捕"],
            max_titles=3,
            max_workers=1,
        )

        self.assertIn("逆时追捕", checked)
        self.assertNotIn("逆时追捕", kept)
        self.assertEqual(removed, [("逆时追捕", "豆瓣单集片长 15 分钟")])
        self.assertEqual(protected, [])

    def test_extract_calendar_title_states_resets_after_short_drama_section(self):
        text = """
【网络短剧追更日历】短剧更新
《短剧甲》上线
【近期待播或待定档的新剧】
《长剧甲》有望近期开播
        """.strip()

        titles, target_lines, title_states = extract_calendar_title_states(
            text=text,
            include_keywords=["上线", "开播"],
            post_date=None,
            finish_keywords=["完结", "收官", "大结局"],
            finish_exclude_keywords=["未完结"],
        )

        self.assertNotIn("短剧甲", titles)
        self.assertNotIn("短剧甲", title_states)
        self.assertIn("长剧甲", titles)
        self.assertIn("长剧甲", title_states)
        joined_lines = "\n".join(target_lines)
        self.assertNotIn("短剧甲", joined_lines)
        self.assertIn("长剧甲", joined_lines)

    def test_extract_calendar_title_states_skips_short_drama_single_line_hint(self):
        text = """
【近期待播或待定档的新剧】
景研竣、崔宝月主演的短剧《侦宋》4月14日桃厂上线
白宇帆、于文文主演的电视剧《高兴》有望近期桃厂上线
        """.strip()

        titles, target_lines, title_states = extract_calendar_title_states(
            text=text,
            include_keywords=["上线", "开播"],
            post_date=None,
            finish_keywords=["完结", "收官", "大结局"],
            finish_exclude_keywords=["未完结"],
        )

        self.assertNotIn("侦宋", titles)
        self.assertNotIn("侦宋", title_states)
        self.assertIn("高兴", titles)
        self.assertIn("高兴", title_states)
        joined_lines = "\n".join(target_lines)
        self.assertNotIn("侦宋", joined_lines)
        self.assertIn("高兴", joined_lines)

    def test_extract_calendar_title_states_skips_short_drama_in_upcoming_section(self):
        text = """
【即将播出的新剧】
周历杰、包晨希主演的短剧《冰淇淋的夏天》7月6日桃厂上线
宋威龙、张婧仪主演的都市剧《野狗骨头》7月5日湖南卫视开播
        """.strip()

        titles, target_lines, title_states = extract_calendar_title_states(
            text=text,
            include_keywords=["上线", "开播"],
            post_date=None,
            finish_keywords=["完结", "收官", "大结局"],
            finish_exclude_keywords=["未完结"],
        )

        self.assertNotIn("冰淇淋的夏天", titles)
        self.assertNotIn("冰淇淋的夏天", title_states)
        self.assertIn("野狗骨头", titles)
        self.assertIn("野狗骨头", title_states)
        joined_lines = "\n".join(target_lines)
        self.assertNotIn("冰淇淋的夏天", joined_lines)
        self.assertIn("野狗骨头", joined_lines)

    def test_tmdb_short_drama_classifier_catches_cn_short_and_protects_anime_and_us(self):
        from scripts.update_drama_calendar_env import _classify_tmdb_tv_short_drama

        # 华语短剧：单集 20 分钟 + 悬疑流派 -> 拦截
        dec, reason = _classify_tmdb_tv_short_drama({
            "episode_run_time": [20],
            "origin_country": ["CN"],
            "genres": [{"id": 9648, "name": "悬疑"}],
            "overview": "DNA鉴定故事",
        }, category="tv")
        self.assertTrue(dec)
        self.assertIn("20", reason)

        # 华语短剧：episode_run_time 为空但 last_episode_to_air.runtime=12 -> 拦截
        dec, reason = _classify_tmdb_tv_short_drama({
            "episode_run_time": [],
            "last_episode_to_air": {"runtime": 12},
            "origin_country": ["CN"],
            "genres": [{"id": 18, "name": "剧情"}],
            "overview": "",
        }, category="tv")
        self.assertTrue(dec)
        self.assertIn("12", reason)

        # 简介命中爽剧/竖屏标记 -> 拦截
        dec, _ = _classify_tmdb_tv_short_drama({
            "episode_run_time": [],
            "origin_country": ["CN"],
            "genres": [{"id": 18, "name": "剧情"}],
            "overview": "一部节奏极快的竖屏爽剧",
        }, category="tv")
        self.assertTrue(dec)

        # 国漫（流派 16）即使单集 18 分钟也必须保留
        dec, _ = _classify_tmdb_tv_short_drama({
            "episode_run_time": [18],
            "origin_country": ["CN"],
            "genres": [{"id": 16, "name": "动画"}],
            "overview": "",
        }, category="tv")
        self.assertFalse(dec)

        # 欧美情景喜剧 20 分钟必须保留
        dec, _ = _classify_tmdb_tv_short_drama({
            "episode_run_time": [20],
            "origin_country": ["US"],
            "genres": [{"id": 35, "name": "喜剧"}],
            "overview": "",
        }, category="tv")
        self.assertFalse(dec)

        # 正常国产长剧 45 分钟必须保留
        dec, _ = _classify_tmdb_tv_short_drama({
            "episode_run_time": [45],
            "origin_country": ["CN"],
            "genres": [{"id": 18, "name": "剧情"}],
            "overview": "",
        }, category="tv")
        self.assertFalse(dec)


if __name__ == "__main__":
    unittest.main()
