import hashlib
import unittest
from unittest.mock import patch

import requests

import app.app as app_module


class _FakeResponse:
    def __init__(self, status_code=200, text="", payload=None):
        self.status_code = status_code
        self.text = text
        self._payload = payload if payload is not None else {}

    def json(self):
        return self._payload


class EmbyRoleLocalizationAiTestCase(unittest.TestCase):
    def test_domestic_actor_is_inferred_from_studio_actor_number_path(self):
        item = {"Path": "/media/av/国产传媒/果冻传媒/苏然/91CM-209/91CM-209.strm", "People": []}
        self.assertEqual(app_module._emby_actor_from_domestic_media_path(item), "苏然")

    def test_domestic_actor_inference_rejects_studio_name(self):
        item = {"Path": "/media/av/国产传媒/果冻传媒/91CM-209/91CM-209.strm", "People": []}
        self.assertEqual(app_module._emby_actor_from_domestic_media_path(item), "")

    def setUp(self):
        with app_module._DOUBAN_ROLE_CACHE_LOCK:
            app_module._DOUBAN_ROLE_CACHE.clear()
        with app_module._DOUBAN_SUBJECT_SEARCH_CACHE_LOCK:
            app_module._DOUBAN_SUBJECT_SEARCH_CACHE.clear()
        app_module._DOUBAN_ROLE_LAST_REQUEST_AT = 0.0
        app_module._DOUBAN_ROLE_BACKOFF_UNTIL = 0.0
        app_module._DOUBAN_ROLE_FAILURE_COUNT = 0

    def _ai_cfg(self):
        return {
            "base_url": "https://ai.example/v1",
            "api_key": "key",
            "model": "model",
        }

    def _roles(self):
        return [{"index": 0, "person": "Actor", "role": "Stone"}]

    def test_format_localized_role_adds_actor_prefix_once(self):
        self.assertEqual(app_module._format_localized_emby_role_name("林黛玉"), "饰 林黛玉")
        self.assertEqual(app_module._format_localized_emby_role_name("饰 林黛玉"), "饰 林黛玉")
        self.assertEqual(app_module._format_localized_emby_role_name("饰演林黛玉"), "饰 林黛玉")
        self.assertEqual(app_module._format_localized_emby_role_name("梁咏琪饰"), "饰 梁咏琪")
        self.assertEqual(app_module._format_localized_emby_role_name("饰 小龙女Siu-lung-noi"), "饰 小龙女")
        self.assertEqual(app_module._format_localized_emby_role_name("梁咏琪饰", prefix_mode="none"), "梁咏琪")
        self.assertEqual(app_module._format_localized_emby_role_name("徐文昌是个"), "饰 徐文昌")
        self.assertEqual(app_module._format_localized_emby_role_name("战功的冯石将"), "饰 冯石")
        self.assertEqual(app_module._format_localized_emby_role_name("Stone"), "")

    def test_extract_douban_roles_ignores_generic_actor_role(self):
        html = """
        <li class="celebrity">
            <a title="欧阳奋强">欧阳奋强</a>
            <span class="role" title="饰 贾宝玉">饰 贾宝玉</span>
        </li>
        <li class="celebrity">
            <a title="陈晓旭">陈晓旭</a>
            <span class="role" title="演员">演员</span>
        </li>
        """

        roles = app_module._extract_douban_celebrity_roles_from_html(html)

        self.assertEqual(roles.get(app_module._normalize_douban_person_key("欧阳奋强")), "贾宝玉")
        self.assertNotIn(app_module._normalize_douban_person_key("陈晓旭"), roles)

    def test_extract_douban_roles_supports_bilingual_actor_with_character(self):
        html = """
        <li class="celebrity">
            <a title="何政军 Zhengjun He">何政军 Zhengjun He</a>
            <span class="role" title="演员 Actor (饰 肖克俭)">演员 Actor (饰 肖克俭)</span>
        </li>
        """
        roles = app_module._extract_douban_celebrity_roles_from_html(html)

        self.assertEqual(app_module._normalize_douban_person_key("何政军 Zhengjun He"), "何政军")
        self.assertEqual(roles.get("何政军"), "肖克俭")

    def test_match_douban_roles_to_emby_candidates(self):
        item = {"ProviderIds": {"Douban": "1234567"}}
        candidates = [
            {"index": 0, "person": "欧阳奋强", "role": "Baoyu"},
            {"index": 1, "person": "陈晓旭", "role": "Daiyu"},
        ]

        with patch.object(
            app_module,
            "_fetch_douban_celebrity_roles",
            return_value=({
                app_module._normalize_douban_person_key("欧阳奋强"): "贾宝玉",
                app_module._normalize_douban_person_key("陈晓旭"): "林黛玉",
            }, ""),
        ):
            translations, subject_id, err = app_module._match_douban_roles_to_emby_candidates(item, candidates)

        self.assertEqual(subject_id, "1234567")
        self.assertEqual(err, "")
        self.assertEqual(translations, {0: "贾宝玉", 1: "林黛玉"})

    def test_resolve_douban_subject_id_from_item_uses_title_year_suggest(self):
        item = {
            "Name": "潮爆大状",
            "OriginalTitle": "",
            "ProductionYear": 2006,
            "ProviderIds": {},
        }
        payload = [
            {"id": "1111111", "title": "潮爆大状", "year": "2005"},
            {"id": "2222222", "title": "潮爆大状", "year": "2006"},
        ]
        with patch.object(app_module, "_douban_role_rate_limit_before_request", return_value=""), \
             patch.object(app_module, "_douban_role_record_request_result", return_value=None), \
             patch.object(app_module, "_requests_get", return_value=_FakeResponse(payload=payload)):
            subject_id, err = app_module._resolve_douban_subject_id_from_item(item)

        self.assertEqual(subject_id, "2222222")
        self.assertEqual(err, "")

    def test_match_douban_roles_auto_resolves_subject_when_provider_missing(self):
        item = {
            "Name": "潮爆大状",
            "ProductionYear": 2006,
            "ProviderIds": {},
        }
        candidates = [{"index": 0, "person": "欧阳震华", "role": "Ben"}]

        with patch.object(app_module, "_resolve_douban_subject_id_from_item", return_value=("7654321", "")), \
             patch.object(
                 app_module,
                 "_fetch_douban_celebrity_roles",
                 return_value=({
                     app_module._normalize_douban_person_key("欧阳震华"): "唐定其",
                 }, ""),
             ):
            translations, subject_id, err = app_module._match_douban_roles_to_emby_candidates(item, candidates)

        self.assertEqual(subject_id, "7654321")
        self.assertEqual(err, "")
        self.assertEqual(translations, {0: "唐定其"})

    def test_match_douban_roles_returns_auto_resolve_error_when_not_found(self):
        item = {
            "Name": "未知剧名",
            "ProductionYear": 2026,
            "ProviderIds": {},
        }
        candidates = [{"index": 0, "person": "A", "role": "B"}]
        with patch.object(app_module, "_resolve_douban_subject_id_from_item", return_value=("", "豆瓣自动检索未命中")):
            translations, subject_id, err = app_module._match_douban_roles_to_emby_candidates(item, candidates)

        self.assertEqual(translations, {})
        self.assertEqual(subject_id, "")
        self.assertIn("自动检索未命中", err)

    def test_overview_candidate_trims_narrative_verbs(self):
        overview = "为了逼迫徐文杰就范，昌万年绑架了他的女儿。徐文杰知道了太多不可告人的秘密。"

        candidates = app_module._extract_role_name_candidates_from_overview(overview)
        translations = app_module._match_roles_from_overview_candidates(
            [{"index": 0, "person": "袁文康", "role": "Wenjie"}],
            candidates,
        )

        self.assertIn("徐文杰", candidates)
        self.assertNotIn("文杰就范", candidates)
        self.assertEqual(translations, {0: "徐文杰"})

    def test_overview_match_recovers_name_from_noisy_phrase(self):
        overview = "矿工张保民为了寻找失踪的儿子，律师徐文杰试图说服他离开。"
        candidates = app_module._extract_role_name_candidates_from_overview(overview)
        translations = app_module._match_roles_from_overview_candidates(
            [
                {"index": 0, "person": "宋洋", "role": "Zhang Baomin"},
                {"index": 1, "person": "袁文康", "role": "Xu Wenjie"},
            ],
            candidates,
        )
        self.assertEqual(translations, {0: "张保民", 1: "徐文杰"})

    def test_overview_match_strips_noisy_prefix_and_suffix_phrase(self):
        candidates = ["骗张保民自己", "徐文杰。你这个什么玩意"]
        translations = app_module._match_roles_from_overview_candidates(
            [
                {"index": 0, "person": "宋洋", "role": "Zhang Baomin"},
                {"index": 1, "person": "袁文康", "role": "Xu Wenjie"},
            ],
            candidates,
        )

        self.assertEqual(translations, {0: "张保民", 1: "徐文杰"})

    def test_strip_role_narrative_tail_splits_mid_sentence(self):
        self.assertEqual(app_module._strip_role_narrative_tail("徐文昌是个"), "徐文昌")
        self.assertEqual(app_module._strip_role_narrative_tail("饰 徐文昌在调查"), "徐文昌")
        self.assertEqual(app_module._strip_role_narrative_tail("饰 战功的冯石将"), "冯石")

    def test_overview_candidates_exclude_generic_role_words(self):
        overview = "该剧由多位演员主演，导演也在片中客串。"
        candidates = app_module._extract_role_name_candidates_from_overview(overview)
        self.assertNotIn("演员", candidates)
        self.assertNotIn("主演", candidates)
        self.assertNotIn("导演", candidates)

    def test_full_mode_can_repair_suspicious_cjk_role(self):
        item = {"People": [{"Type": "Actor", "Name": "袁文康", "Role": "饰 文杰就范"}]}
        overview_candidates = ["徐文杰", "昌万年"]

        candidates = app_module._emby_item_role_candidates(item, mode="full")
        corrected = app_module._correct_cjk_role_from_overview_candidates(
            candidates[0]["role"],
            overview_candidates,
        )

        self.assertEqual([candidate["role"] for candidate in candidates], ["饰 文杰就范"])
        self.assertEqual(corrected, "徐文杰")

    def test_full_mode_includes_role_with_descriptive_prefix_noise(self):
        item = {"People": [{"Type": "Actor", "Name": "李雪健", "Role": "饰 战功的冯石将"}]}

        candidates = app_module._emby_item_role_candidates(item, mode="full")

        self.assertEqual([candidate["role"] for candidate in candidates], ["饰 战功的冯石将"])

    def test_incremental_mode_includes_suspicious_cjk_role(self):
        item = {"People": [{"Type": "Actor", "Name": "宋洋", "Role": "饰 骗张保民自己"}]}

        candidates = app_module._emby_item_role_candidates(item, mode="incremental")

        self.assertEqual([candidate["role"] for candidate in candidates], ["饰 骗张保民自己"])

    def test_incremental_mode_includes_cjk_role_with_trailing_latin_alias(self):
        item = {"People": [{"Type": "Actor", "Name": "李若彤", "Role": "饰 小龙女Siu-lung-noi"}]}

        candidates = app_module._emby_item_role_candidates(item, mode="incremental")

        self.assertEqual([candidate["role"] for candidate in candidates], ["饰 小龙女Siu-lung-noi"])

    def test_correct_cjk_role_can_trim_noisy_phrase_without_overview(self):
        corrected = app_module._correct_cjk_role_from_overview_candidates("饰 骗张保民自己", [])
        self.assertEqual(corrected, "张保民")

    def test_correct_cjk_role_keeps_alias_style_name(self):
        corrected = app_module._correct_cjk_role_from_overview_candidates("饰 瓦西里/刘玉虎", ["刘玉虎"])
        self.assertEqual(corrected, "瓦西里/刘玉虎")

    def test_incremental_mode_skips_non_suspicious_alias_cjk_role(self):
        item = {"People": [{"Type": "Actor", "Name": "亚历山大·库兹涅佐夫", "Role": "饰 瓦西里/刘玉虎"}]}

        candidates = app_module._emby_item_role_candidates(item, mode="incremental")

        self.assertEqual(candidates, [])

    def test_incremental_mode_includes_generic_actor_role(self):
        item = {"People": [{"Type": "Actor", "Name": "何政军", "Role": "演员"}]}

        candidates = app_module._emby_item_role_candidates(item, mode="incremental")

        self.assertEqual([candidate["role"] for candidate in candidates], ["演员"])

    def test_full_mode_formats_existing_cjk_role_without_ai(self):
        role = "支宁"

        translated = app_module._strip_emby_role_actor_prefix(role)
        localized = app_module._format_localized_emby_role_name(translated)

        self.assertEqual(translated, "支宁")
        self.assertEqual(localized, "饰 支宁")

    def test_douban_fetch_rate_limits_and_caches_success(self):
        html = """
        <li class="celebrity">
            <a title="欧阳奋强">欧阳奋强</a>
            <span class="role" title="饰 贾宝玉">饰 贾宝玉</span>
        </li>
        """
        with patch.object(app_module, "_fetch_douban_html_with_sec_solver", return_value=(html, "", 200)) as fetch_mock, \
             patch.object(app_module.time, "sleep", return_value=None) as sleep_mock:
            roles, err = app_module._fetch_douban_celebrity_roles("1234567")
            cached_roles, cached_err = app_module._fetch_douban_celebrity_roles("1234567")

        self.assertEqual(err, "")
        self.assertEqual(cached_err, "")
        self.assertEqual(roles, cached_roles)
        self.assertEqual(fetch_mock.call_count, 1)
        sleep_mock.assert_not_called()

    def test_douban_fetch_backs_off_after_risk_status(self):
        with patch.object(app_module, "_fetch_douban_html_with_sec_solver", return_value=("", "", 429)) as fetch_mock, \
             patch.object(app_module.time, "sleep", return_value=None):
            roles, err = app_module._fetch_douban_celebrity_roles("1234567")
            blocked_roles, blocked_err = app_module._fetch_douban_celebrity_roles("7654321")

        self.assertEqual(roles, {})
        self.assertIn("HTTP 429", err)
        self.assertEqual(blocked_roles, {})
        self.assertIn("退避中", blocked_err)
        self.assertEqual(fetch_mock.call_count, 1)

    def test_douban_fetch_detects_captcha_page(self):
        with patch.object(app_module, "_fetch_douban_html_with_sec_solver", return_value=("检测到异常请求，请输入验证码", "", 200)), \
             patch.object(app_module.time, "sleep", return_value=None):
            roles, err = app_module._fetch_douban_celebrity_roles("1234567")

        self.assertEqual(roles, {})
        self.assertEqual(err, "豆瓣疑似风控页面")
        self.assertGreater(app_module._DOUBAN_ROLE_BACKOFF_UNTIL, 0)

    def test_douban_fetch_propagates_sec_solver_error(self):
        with patch.object(
            app_module,
            "_fetch_douban_html_with_sec_solver",
            return_value=("", "豆瓣安全校验未通过", 200),
        ), patch.object(app_module.time, "sleep", return_value=None):
            roles, err = app_module._fetch_douban_celebrity_roles("1234567")

        self.assertEqual(roles, {})
        self.assertEqual(err, "豆瓣安全校验未通过")

    def test_douban_sec_nonce_solver_returns_valid_nonce(self):
        nonce = app_module._solve_douban_sec_challenge_nonce("unit-test-cha", difficulty=1, max_nonce=100000)
        self.assertTrue(nonce.isdigit())
        digest = hashlib.sha512(f"unit-test-cha{nonce}".encode("utf-8")).hexdigest()
        self.assertTrue(digest.startswith("0"))

    def test_ai_translate_retries_timeout(self):
        ok_response = _FakeResponse(
            payload={
                "choices": [
                    {"message": {"content": '{"translations":[{"index":0,"zh":"石头"}]}'}}
                ]
            }
        )

        with patch.object(
            app_module,
            "_requests_post",
            side_effect=[requests.exceptions.ReadTimeout("slow"), ok_response],
        ) as post_mock, patch.object(app_module.time, "sleep", return_value=None):
            translations, err = app_module._ai_translate_emby_roles(
                self._ai_cfg(),
                "飞虎雄师",
                "2002",
                "Movie",
                self._roles(),
            )

        self.assertEqual(err, "")
        self.assertEqual(translations, {0: "石头"})
        self.assertEqual(post_mock.call_count, 2)

    def test_ai_translate_falls_back_without_response_format(self):
        bad_response = _FakeResponse(status_code=400, text="unsupported response_format")
        ok_response = _FakeResponse(
            payload={
                "choices": [
                    {"message": {"content": '{"translations":[{"index":0,"zh":"石头"}]}'}}
                ]
            }
        )

        with patch.object(
            app_module,
            "_requests_post",
            side_effect=[bad_response, ok_response],
        ) as post_mock, patch.object(app_module.time, "sleep", return_value=None):
            translations, err = app_module._ai_translate_emby_roles(
                self._ai_cfg(),
                "飞虎雄师",
                "2002",
                "Movie",
                self._roles(),
            )

        self.assertEqual(err, "")
        self.assertEqual(translations, {0: "石头"})
        self.assertEqual(post_mock.call_count, 2)
        self.assertNotIn("response_format", post_mock.call_args.kwargs["json"])

    def test_ai_translate_uses_configured_timeout_and_retry_times(self):
        cfg = self._ai_cfg()
        cfg["timeout_seconds"] = 45
        cfg["retry_times"] = 1
        with patch.object(
            app_module,
            "_requests_post",
            side_effect=requests.exceptions.ReadTimeout("slow"),
        ) as post_mock, patch.object(app_module.time, "sleep", return_value=None):
            translations, err = app_module._ai_translate_emby_roles(
                cfg,
                "飞虎雄师",
                "2002",
                "Movie",
                self._roles(),
            )

        self.assertEqual(translations, {})
        self.assertIn("已重试 1 次", err)
        self.assertEqual(post_mock.call_count, 2)
        for call in post_mock.call_args_list:
            self.assertEqual(call.kwargs.get("timeout"), 45)

    def test_post_role_localization_request_reports_retry_progress(self):
        ok_response = _FakeResponse(status_code=200, text="{}", payload={"ok": True})
        events = []

        with patch.object(
            app_module,
            "_requests_post",
            side_effect=[requests.exceptions.ReadTimeout("slow"), ok_response],
        ), patch.object(app_module.time, "sleep", return_value=None):
            resp, err = app_module._post_role_localization_ai_request(
                "https://ai.example/v1/chat/completions",
                {"Authorization": "Bearer key"},
                {"model": "x", "messages": []},
                timeout_seconds=20,
                retry_times=1,
                progress_cb=lambda event: events.append(dict(event or {})),
            )

        self.assertEqual(err, "")
        self.assertIsNotNone(resp)
        phases = [str(event.get("phase") or "") for event in events]
        self.assertIn("attempt", phases)
        self.assertIn("retry", phases)
        self.assertIn("success", phases)
        retry_events = [event for event in events if str(event.get("phase") or "") == "retry"]
        self.assertTrue(retry_events)
        self.assertEqual(int(retry_events[0].get("wait_seconds") or 0), 2)

    def test_ai_translate_ignores_low_quality_placeholder_output(self):
        placeholder_response = _FakeResponse(
            payload={
                "choices": [
                    {"message": {"content": '{"translations":[{"index":0,"zh":"员"}]}'}}
                ]
            }
        )

        with patch.object(
            app_module,
            "_requests_post",
            return_value=placeholder_response,
        ):
            translations, err = app_module._ai_translate_emby_roles(
                self._ai_cfg(),
                "古剑奇谭之悲歌咒",
                "2021",
                "Movie",
                [{"index": 0, "person": "演员A", "role": "饰 员"}],
            )

        self.assertEqual(translations, {})
        self.assertIn("低质量占位词", err)

    def test_low_quality_localized_role_detector(self):
        self.assertTrue(app_module._is_low_quality_localized_role("员"))
        self.assertTrue(app_module._is_low_quality_localized_role("饰 某"))
        self.assertTrue(app_module._is_low_quality_localized_role("甲乙"))
        self.assertFalse(app_module._is_low_quality_localized_role("徐文杰"))
        self.assertFalse(app_module._is_low_quality_localized_role("瓦西里/刘玉虎"))

    def test_incremental_mode_prefers_ai_over_overview_pinyin_match(self):
        config = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "key",
                    "user_id": "user",
                    "library_ids": "lib1",
                },
                "emby_role_localization": {
                    "ai_base_url": "https://ai.example/v1",
                    "ai_api_key": "ai-key",
                    "ai_model": "model",
                    "max_items": 1,
                    "item_delay_ms": 0,
                    "mode": "incremental",
                    "role_prefix_mode": "with_prefix",
                },
            }
        }
        detail = {
            "Id": "item-1",
            "Name": "暴裂无声",
            "Type": "Movie",
            "ProductionYear": 2017,
            "Overview": "矿工张保民为了寻找失踪的儿子，律师徐文杰试图说服他离开。",
            "People": [{"Type": "Actor", "Name": "宋洋", "Role": "Zhang Baomin"}],
            "ProviderIds": {},
        }
        with patch.object(app_module, "_emby_resolve_user_id", return_value=("user", "")), \
             patch.object(app_module, "_emby_fetch_recent_role_localization_items", return_value=([{"Id": "item-1"}], "")), \
             patch.object(app_module, "_load_emby_role_localization_auto_state_data", return_value={"seen_item_ids": ["known-item"], "last_seen_date_created": "", "updated_at": 0}), \
             patch.object(app_module, "_save_emby_role_localization_auto_state_data", return_value=None), \
             patch.object(app_module, "_emby_fetch_role_item_detail", return_value=(detail, "")), \
             patch.object(app_module, "_match_douban_roles_to_emby_candidates", return_value=({}, "", "")), \
             patch.object(app_module, "_ai_translate_emby_roles", return_value=({0: "张保民"}, "")) as ai_mock, \
             patch.object(app_module, "_emby_update_item_people_roles", return_value=(True, "")):
            result = app_module._run_emby_role_localization_once(config, mode_override="incremental")

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("summary", {}).get("translated_roles"), 1)
        self.assertEqual(ai_mock.call_count, 1)

    def test_full_mode_still_uses_ai_when_douban_misses(self):
        config = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "key",
                    "user_id": "user",
                    "library_ids": "lib1",
                },
                "emby_role_localization": {
                    "ai_base_url": "https://ai.example/v1",
                    "ai_api_key": "ai-key",
                    "ai_model": "model",
                    "max_items": 1,
                    "item_delay_ms": 0,
                    "mode": "full",
                    "role_prefix_mode": "with_prefix",
                },
            }
        }
        detail = {
            "Id": "item-1",
            "Name": "暴裂无声",
            "Type": "Movie",
            "ProductionYear": 2017,
            "Overview": "矿工张保民为了寻找失踪的儿子，律师徐文杰试图说服他离开。",
            "People": [{"Type": "Actor", "Name": "宋洋", "Role": "Zhang Baomin"}],
            "ProviderIds": {},
        }
        with patch.object(app_module, "_emby_resolve_user_id", return_value=("user", "")), \
             patch.object(app_module, "_emby_fetch_role_localization_items", return_value=([{"Id": "item-1"}], "")), \
             patch.object(app_module, "_emby_fetch_role_item_detail", return_value=(detail, "")), \
             patch.object(app_module, "_match_douban_roles_to_emby_candidates", return_value=({}, "", "")), \
             patch.object(app_module, "_ai_translate_emby_roles", return_value=({0: "张保民"}, "")) as ai_mock, \
             patch.object(app_module, "_emby_update_item_people_roles", return_value=(True, "")):
            result = app_module._run_emby_role_localization_once(config, mode_override="full")

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("summary", {}).get("translated_roles"), 1)
        self.assertEqual(ai_mock.call_count, 1)

    def test_incremental_mode_does_not_consume_low_quality_local_match(self):
        config = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "key",
                    "user_id": "user",
                    "library_ids": "lib1",
                },
                "emby_role_localization": {
                    "ai_base_url": "https://ai.example/v1",
                    "ai_api_key": "ai-key",
                    "ai_model": "model",
                    "max_items": 1,
                    "item_delay_ms": 0,
                    "mode": "incremental",
                    "role_prefix_mode": "with_prefix",
                },
            }
        }
        detail = {
            "Id": "item-1",
            "Name": "古剑奇谭之悲歌咒",
            "Type": "Movie",
            "ProductionYear": 2021,
            "Overview": "乱世中众人起义。",
            "People": [{"Type": "Actor", "Name": "演员A", "Role": "饰 员"}],
            "ProviderIds": {},
        }
        with patch.object(app_module, "_emby_resolve_user_id", return_value=("user", "")), \
             patch.object(app_module, "_emby_fetch_recent_role_localization_items", return_value=([{"Id": "item-1"}], "")), \
             patch.object(app_module, "_load_emby_role_localization_auto_state_data", return_value={"seen_item_ids": ["known-item"], "last_seen_date_created": "", "updated_at": 0}), \
             patch.object(app_module, "_save_emby_role_localization_auto_state_data", return_value=None), \
             patch.object(app_module, "_emby_fetch_role_item_detail", return_value=(detail, "")), \
             patch.object(app_module, "_match_douban_roles_to_emby_candidates", return_value=({}, "", "")), \
             patch.object(app_module, "_ai_translate_emby_roles", return_value=({0: "义军士兵"}, "")) as ai_mock, \
             patch.object(app_module, "_emby_update_item_people_roles", return_value=(True, "")):
            result = app_module._run_emby_role_localization_once(config, mode_override="incremental")

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("summary", {}).get("translated_roles"), 1)
        self.assertEqual(ai_mock.call_count, 1)

    def test_ai_failure_is_recorded_for_later_retry(self):
        config = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "key",
                    "user_id": "user",
                    "library_ids": "lib1",
                },
                "emby_role_localization": {
                    "ai_base_url": "https://ai.example/v1",
                    "ai_api_key": "ai-key",
                    "ai_model": "model",
                    "max_items": 1,
                    "item_delay_ms": 0,
                    "mode": "incremental",
                    "role_prefix_mode": "with_prefix",
                },
            }
        }
        detail = {
            "Id": "item-1",
            "Name": "暴裂无声",
            "Type": "Movie",
            "ProductionYear": 2017,
            "Overview": "",
            "People": [{"Type": "Actor", "Name": "宋洋", "Role": "Zhang Baomin"}],
            "ProviderIds": {},
        }
        with patch.object(app_module, "_emby_resolve_user_id", return_value=("user", "")), \
             patch.object(app_module, "_emby_fetch_recent_role_localization_items", return_value=([{"Id": "item-1"}], "")), \
             patch.object(app_module, "_load_emby_role_localization_auto_state_data", return_value={"seen_item_ids": ["known-item"], "last_seen_date_created": "", "updated_at": 0}), \
             patch.object(app_module, "_save_emby_role_localization_auto_state_data", return_value=None), \
             patch.object(app_module, "_emby_fetch_role_item_detail", return_value=(detail, "")), \
             patch.object(app_module, "_match_douban_roles_to_emby_candidates", return_value=({}, "", "")), \
             patch.object(app_module, "_ai_translate_emby_roles", return_value=({}, "ReadTimeout: AI timeout")), \
             patch.object(app_module, "_emby_update_item_people_roles") as update_mock, \
             patch.object(app_module, "_upsert_emby_role_localization_failure") as failure_mock:
            result = app_module._run_emby_role_localization_once(config, mode_override="incremental")

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("summary", {}).get("ai_failed"), 1)
        self.assertEqual(result.get("summary", {}).get("failure_list_added"), 1)
        update_mock.assert_not_called()
        failure_mock.assert_called_once()
        failure_entry = failure_mock.call_args.args[0]
        self.assertEqual(failure_entry.get("item_id"), "item-1")
        self.assertEqual(failure_entry.get("title"), "暴裂无声")
        self.assertIn("timeout", failure_entry.get("err"))

    def test_retry_failure_action_submits_failed_items(self):
        client = app_module.app.test_client()
        with client.session_transaction() as sess:
            sess["logged_in"] = True

        failures = [{
            "item_id": "item-1",
            "title": "失败条目",
            "year": "2024",
            "media_type": "Movie",
        }]
        with patch.object(app_module, "load_config", return_value={"drama_calendar": {}}), \
             patch.object(app_module, "get_emby_role_localization_failure_items", return_value=failures), \
             patch.object(app_module, "_start_emby_role_localization_background", return_value=True) as start_mock, \
             patch.object(app_module, "_append_emby_manage_log", return_value=None):
            response = client.post(
                "/emby",
                data={"action": "run_emby_role_localization_failures"},
                follow_redirects=False,
            )

        self.assertEqual(response.status_code, 302)
        start_mock.assert_called_once()
        kwargs = start_mock.call_args.kwargs
        self.assertEqual(kwargs.get("trigger"), "manual_failed_retry")
        self.assertEqual(kwargs.get("mode_override"), "full")
        self.assertEqual(kwargs.get("candidate_items"), [{
            "Id": "item-1",
            "Name": "失败条目",
            "ProductionYear": "2024",
            "Type": "Movie",
        }])

    def test_incremental_mode_prefilter_skips_detail_and_delay_for_noop_items(self):
        config = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "key",
                    "user_id": "user",
                    "library_ids": "lib1",
                },
                "emby_role_localization": {
                    "ai_base_url": "https://ai.example/v1",
                    "ai_api_key": "ai-key",
                    "ai_model": "model",
                    "max_items": 2,
                    "item_delay_ms": 200,
                    "mode": "incremental",
                    "role_prefix_mode": "with_prefix",
                },
            }
        }
        items = [
            {
                "Id": "item-skip",
                "Name": "已中文化条目",
                "People": [{"Type": "Actor", "Name": "欧阳奋强", "Role": "饰 贾宝玉"}],
            },
            {
                "Id": "item-need",
                "Name": "待处理条目",
                "People": [{"Type": "Actor", "Name": "Stone", "Role": "Stone"}],
            },
        ]
        detail = {
            "Id": "item-need",
            "Name": "待处理条目",
            "Type": "Movie",
            "ProductionYear": 2024,
            "Overview": "",
            "People": [{"Type": "Actor", "Name": "Stone", "Role": "Stone"}],
            "ProviderIds": {},
        }

        with patch.object(app_module, "_emby_resolve_user_id", return_value=("user", "")), \
             patch.object(app_module, "_emby_fetch_recent_role_localization_items", return_value=(items, "")), \
             patch.object(app_module, "_load_emby_role_localization_auto_state_data", return_value={"seen_item_ids": ["known-item"], "last_seen_date_created": "", "updated_at": 0}), \
             patch.object(app_module, "_save_emby_role_localization_auto_state_data", return_value=None), \
             patch.object(app_module, "_emby_fetch_role_item_detail", return_value=(detail, "")) as detail_mock, \
             patch.object(app_module, "_match_douban_roles_to_emby_candidates", return_value=({}, "", "")), \
             patch.object(app_module, "_ai_translate_emby_roles", return_value=({0: "斯通"}, "")), \
             patch.object(app_module, "_emby_update_item_people_roles", return_value=(True, "")), \
             patch.object(app_module.time, "sleep", return_value=None) as sleep_mock:
            result = app_module._run_emby_role_localization_once(config, mode_override="incremental")

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("summary", {}).get("scanned"), 2)
        self.assertEqual(result.get("summary", {}).get("updated_items"), 1)
        self.assertEqual(result.get("summary", {}).get("no_people_or_roles"), 1)
        self.assertEqual(detail_mock.call_count, 1)
        sleep_mock.assert_not_called()

    def test_incremental_mode_first_run_builds_baseline_without_full_scan(self):
        config = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "base_url": "http://emby",
                    "api_key": "key",
                    "user_id": "user",
                    "library_ids": "lib1",
                },
                "emby_role_localization": {
                    "ai_base_url": "https://ai.example/v1",
                    "ai_api_key": "ai-key",
                    "ai_model": "model",
                    "max_items": 0,
                    "item_delay_ms": 0,
                    "mode": "incremental",
                    "role_prefix_mode": "with_prefix",
                },
            }
        }
        recent_items = [
            {"Id": "item-1", "DateCreated": "2026-05-10T10:00:00Z"},
            {"Id": "item-2", "DateCreated": "2026-05-10T09:00:00Z"},
        ]

        with patch.object(app_module, "_emby_resolve_user_id", return_value=("user", "")), \
             patch.object(app_module, "_emby_fetch_recent_role_localization_items", return_value=(recent_items, "")), \
             patch.object(app_module, "_load_emby_role_localization_auto_state_data", return_value={"seen_item_ids": [], "last_seen_date_created": "", "updated_at": 0}), \
             patch.object(app_module, "_save_emby_role_localization_auto_state_data", return_value=None) as save_mock, \
             patch.object(app_module, "_emby_fetch_role_item_detail", return_value=({}, "")) as detail_mock:
            result = app_module._run_emby_role_localization_once(config, mode_override="incremental")

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("summary", {}).get("scanned"), 0)
        self.assertIn("已建立入库基线", str(result.get("message") or ""))
        self.assertEqual(detail_mock.call_count, 0)
        self.assertEqual(save_mock.call_count, 1)

    def test_auto_state_lock_is_reentrant_when_saving_inside_lock(self):
        import tempfile
        import threading
        from pathlib import Path

        with tempfile.TemporaryDirectory() as tmpdir:
            state_file = Path(tmpdir) / "emby_role_localization_auto_state.json"
            completed = threading.Event()
            errors = []

            def _worker():
                try:
                    with app_module._EMBY_ROLE_LOCALIZATION_AUTO_STATE_LOCK:
                        app_module._save_emby_role_localization_auto_state_data({
                            "seen_item_ids": ["item-100", "item-101"],
                            "last_seen_date_created": "2026-12-24T14:07:56.0000000Z",
                        })
                    completed.set()
                except Exception as exc:
                    errors.append(exc)

            with patch.object(app_module, "CONFIG_DIR", tmpdir),                  patch.object(app_module, "EMBY_ROLE_LOCALIZATION_AUTO_STATE_FILE", str(state_file)):
                t = threading.Thread(target=_worker, daemon=True)
                t.start()
                t.join(timeout=2.0)

                self.assertTrue(completed.is_set(), "持有自动状态锁再保存状态不应发生死锁")
                self.assertEqual(errors, [])
                loaded = app_module._load_emby_role_localization_auto_state_data()
                self.assertEqual(loaded.get("seen_item_ids"), ["item-100", "item-101"])
                self.assertEqual(loaded.get("last_seen_date_created"), "2026-12-24T14:07:56.0000000Z")


if __name__ == "__main__":
    unittest.main()
