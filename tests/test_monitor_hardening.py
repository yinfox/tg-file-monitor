import asyncio
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import telegram_monitor as tm
from app import bot_monitor
from app.services import bot_message_service


def _fake_msg(msg_id=101, size=1000):
    return SimpleNamespace(
        id=msg_id,
        message="test video",
        grouped_id=None,
        video=SimpleNamespace(mime_type="video/mp4", size=size),
        document=None,
        media=None,
        photo=None,
        audio=None,
    )


def test_download_uses_part_file_and_commits_on_valid_size(tmp_path):
    msg = _fake_msg(msg_id=101, size=1000)
    seen_files = []

    async def fake_download(target, file=None, progress_callback=None):
        seen_files.append(file)
        with open(file, "wb") as f:
            f.write(b"x" * 1000)
        return file

    tm._download_dedup_cache.clear()
    with patch.object(tm, "client", SimpleNamespace(download_media=fake_download)), \
         patch.object(tm, "_check_download_risk_controls", return_value=(True, "", 0)), \
         patch.object(tm, "_get_download_risk_control_config", return_value={"enabled": True, "duplicate_cooldown_seconds": 60}):
        asyncio.run(tm._handle_download_task({
            "msg": msg,
            "restricted_channel_id": -1001,
            "chat_id": -1001,
            "media_type_detected": "video",
            "download_directory": str(tmp_path),
            "restricted_entry": {},
        }))

    assert len(seen_files) == 1
    assert seen_files[0].endswith(".part")
    assert not os.path.exists(seen_files[0])
    final_path = tmp_path / "test video.mp4"
    assert final_path.exists()
    assert final_path.stat().st_size == 1000
    assert len(tm._download_dedup_cache) == 1


def test_download_rejects_and_cleans_truncated_file(tmp_path):
    msg = _fake_msg(msg_id=102, size=1000)

    async def fake_download(target, file=None, progress_callback=None):
        with open(file, "wb") as f:
            f.write(b"x" * 500)  # 50% missing
        return file

    tm._download_dedup_cache.clear()
    with patch.object(tm, "client", SimpleNamespace(download_media=fake_download)), \
         patch.object(tm, "_check_download_risk_controls", return_value=(True, "", 0)), \
         patch.object(tm, "_get_download_risk_control_config", return_value={"enabled": True, "duplicate_cooldown_seconds": 60}):
        asyncio.run(tm._handle_download_task({
            "msg": msg,
            "restricted_channel_id": -1001,
            "chat_id": -1001,
            "media_type_detected": "video",
            "download_directory": str(tmp_path),
            "restricted_entry": {},
        }))

    assert list(tmp_path.iterdir()) == []
    assert len(tm._download_dedup_cache) == 0


def test_download_cleans_part_file_on_failure(tmp_path):
    msg = _fake_msg(msg_id=103, size=1000)

    async def fake_download(target, file=None, progress_callback=None):
        with open(file, "wb") as f:
            f.write(b"x" * 100)
        return None  # timeout / failure

    with patch.object(tm, "client", SimpleNamespace(download_media=fake_download)), \
         patch.object(tm, "_check_download_risk_controls", return_value=(True, "", 0)):
        asyncio.run(tm._handle_download_task({
            "msg": msg,
            "restricted_channel_id": -1001,
            "chat_id": -1001,
            "media_type_detected": "video",
            "download_directory": str(tmp_path),
            "restricted_entry": {},
        }))

    assert list(tmp_path.iterdir()) == []


def test_bot_pending_115_share_is_popped_before_transfer():
    sender_id = 999001
    bot_monitor.PENDING_115_SHARE.clear()
    bot_monitor.PENDING_115_SHARE[sender_id] = {
        "link": "https://115cdn.com/s/sw3test?password=abcd",
        "items": [{"id": "f1", "name": "a.mp4"}],
        "target_cid": "123",
        "account": "primary",
    }
    observed_present_during_transfer = []

    async def fake_transfer(*args, **kwargs):
        observed_present_during_transfer.append(sender_id in bot_monitor.PENDING_115_SHARE)
        return {"success": True}

    event = SimpleNamespace(reply=AsyncMock(), message=SimpleNamespace(text="1"))
    with patch.object(bot_message_service, "_get_115_client_for_account", return_value=(object(), "")), \
         patch.object(bot_monitor, "_receive_115_share_link_with_timeout", side_effect=fake_transfer), \
         patch.object(bot_monitor, "_log_bot_share_transfer_result"), \
         patch.object(bot_monitor, "_append_hdhive_unlock_points_feedback", side_effect=lambda lines, _: lines):
        handled = asyncio.run(bot_message_service.handle_115_share_flow(bot_monitor, event, "1", {}, sender_id))

    assert handled is True
    assert observed_present_during_transfer == [False]
    assert sender_id not in bot_monitor.PENDING_115_SHARE


def test_part_path_respects_name_max():
    long_path = "/tmp/" + ("啊" * 90) + ".mp4"
    part = tm._make_download_part_path(long_path, 42)
    assert part.endswith(".part")
    assert len(os.path.basename(part).encode("utf-8")) <= 240


def test_clean_video_stem_strips_hashtags_urls_promo_and_multiline():
    import datetime
    stem = tm.build_clean_video_stem(
        message_text="🔥 关注频道防失联\n【精选】可爱学妹日常 Vlog #国产 #精选 @somebot https://t.me/abc\n更多资源点击下方进群",
        channel_name="麻豆传媒国产AV首发",
        msg_id=888,
        date_obj=datetime.datetime(2026, 12, 22, 19, 30),
    )
    assert "http" not in stem
    assert "@somebot" not in stem
    assert "#" not in stem
    assert "更多资源" not in stem
    assert "可爱学妹日常" in stem
    assert len(stem.encode("utf-8")) <= 150


def test_clean_video_stem_falls_back_to_channel_date_msgid():
    import datetime
    stem = tm.build_clean_video_stem(
        message_text="https://t.me/onlylink #标签 @bot",
        original_filename="",
        channel_name="😈男人天堂 - 中港台",
        msg_id=12345,
        date_obj=datetime.datetime(2026, 12, 22, 19, 30),
    )
    assert stem.endswith("_20261222_12345")
    assert "男人天堂" in stem
    assert len(stem.encode("utf-8")) <= 150


def test_clean_video_stem_uses_cleaned_original_filename():
    stem = tm.build_clean_video_stem(
        message_text="",
        original_filename="video_01 #tag @chan.mp4",
        channel_name="测试频道",
        msg_id=77,
    )
    assert stem == "video_01"
