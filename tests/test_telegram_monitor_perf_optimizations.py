import json
from unittest.mock import patch

import telegram_monitor as tm


def test_match_keyword_skips_regex_compile_for_plain_literal_miss():
    with patch.object(tm, "_compile_keyword_regex", side_effect=AssertionError("should not compile plain literal")):
        assert tm.match_keyword("藏海传", "这是一条完全无关的消息") is False
        assert tm.match_keyword("藏海传", "今日更新：藏海传 第10集") is True

    # Real regex patterns still compile and match normally
    assert tm.match_keyword(r"第\d+集", "今日更新 第12集 4K") is True
    assert tm.match_keyword(r"4K|2160p", "最新 2160P 资源") is True


def test_evaluate_channel_whitelists_short_circuits_on_channel_miss():
    with patch.object(tm, "extract_title_match_scope", side_effect=AssertionError("should short-circuit before drama scan")):
        allowed, drama_hit, missed = tm._evaluate_channel_whitelists(
            "普通消息内容",
            channel_whitelist=["4K"],
            tv_whitelist=[],
            tv_drama_whitelist=["藏海传", "庆余年"],
        )
    assert (allowed, drama_hit, missed) == (False, False, "channel")


def test_precompiled_extract_keywords_and_sanitize_filename():
    kw = tm.extract_keywords("https://t.me/abc @bot 庆余年 第二季 4K?*|")
    assert "庆余年" in kw
    assert "http" not in kw
    assert "@" not in kw

    safe = tm.sanitize_filename("https://example.com @user 测试/片名:4K*.mkv")
    assert "/" not in safe and ":" not in safe and "*" not in safe
    assert "测试片名4K.mkv" == safe


def test_atomic_dump_json_file_leaves_no_tmp_files(tmp_path):
    target = tmp_path / "stats.json"
    tm._atomic_dump_json_file(str(target), {"ok": True, "count": 3})
    assert json.loads(target.read_text(encoding="utf-8")) == {"ok": True, "count": 3}
    assert list(tmp_path.glob("*.tmp*")) == []
