from __future__ import annotations

import json
import types
from unittest.mock import MagicMock

import pytest
from flask import Flask

from app.api_115 import Client115
from app.routes.auto_share_routes import register_auto_share_routes
from app.services import auto_share_115_service as svc


class _FakeP115Client:
    def __init__(self, *, dir_resp=None, send_resp=None, update_resp=None):
        self.dir_resp = dir_resp or {"state": True, "id": "123456"}
        self.send_resp = send_resp or {
            "state": True,
            "data": {
                "share_code": "sw1234abcd",
                "share_url": "https://115cdn.com/s/sw1234abcd?password=ab12",
                "receive_code": "ab12",
                "share_title": "Test Show",
            },
        }
        self.update_resp = update_resp or {"state": True}
        self.calls = []

    def fs_dir_getid(self, path, timeout=None):
        self.calls.append(("fs_dir_getid", path))
        return self.dir_resp

    def share_send(self, payload, timeout=None):
        self.calls.append(("share_send", payload))
        return self.send_resp

    def share_update(self, payload, timeout=None):
        self.calls.append(("share_update", payload))
        return self.update_resp


def _make_client115(fake_p115):
    client = Client115(cookie="")
    client.cookie = "UID=1; CID=2; SEID=3"
    client.p115_client = fake_p115
    return client


def test_client115_get_dir_id_by_path_success_and_not_found(monkeypatch):
    monkeypatch.setattr("app.api_115.P115CLIENT_AVAILABLE", True)
    fake = _FakeP115Client(dir_resp={"state": True, "id": "98765"})
    client = _make_client115(fake)
    res = client.get_dir_id_by_path("媒体库\\剧集\\三体 (2024)")
    assert res == {"success": True, "cid": "98765", "path": "/媒体库/剧集/三体 (2024)"}

    fake_missing = _FakeP115Client(dir_resp={"state": True, "id": 0})
    res_missing = _make_client115(fake_missing).get_dir_id_by_path("/媒体库/不存在")
    assert res_missing["success"] is False
    assert res_missing["error"] == "DIR_NOT_FOUND"
    assert res_missing["risk_control"] is False


def test_client115_create_share_link_and_update_duration(monkeypatch):
    monkeypatch.setattr("app.api_115.P115CLIENT_AVAILABLE", True)
    fake = _FakeP115Client()
    client = _make_client115(fake)
    res = client.create_share_link("555", share_duration=-1, receive_code="xy99")
    assert res["success"] is True
    assert res["share_code"] == "sw1234abcd"
    assert res["receive_code"] == "xy99"
    assert "password=xy99" in res["share_url"]
    assert [c[0] for c in fake.calls] == ["share_send", "share_update"]
    assert fake.calls[1][1]["share_duration"] == -1
    assert fake.calls[1][1]["receive_code"] == "xy99"


def test_client115_create_share_link_detects_risk_control(monkeypatch):
    monkeypatch.setattr("app.api_115.P115CLIENT_AVAILABLE", True)
    fake = _FakeP115Client(send_resp={"state": False, "errno": 990001, "error": "操作过于频繁，请输入验证码"})
    client = _make_client115(fake)
    res = client.create_share_link("555")
    assert res["success"] is False
    assert res["risk_control"] is True


def test_path_map_movie_series_and_whitelist():
    path_map = "/media/movies:/媒体库/电影\n/media/tv:/媒体库/剧集"
    movie_path, err = svc.map_local_path_to_115(
        "/media/movies/Inception (2010)/Inception.2010.mkv", "movie", path_map
    )
    assert err == ""
    assert movie_path == "/媒体库/电影/Inception (2010)"

    series_path, err = svc.map_local_path_to_115(
        "/media/tv/三体 (2024)/Season 01/三体 - S01E05.strm", "series", path_map
    )
    assert err == ""
    assert series_path == "/媒体库/剧集/三体 (2024)"

    blocked, err = svc.map_local_path_to_115("/media/private/secret/a.mkv", "movie", path_map)
    assert blocked == ""
    assert "白名单" in err


def test_parse_media_event_emby_and_symedia():
    emby_payload = {
        "Event": "library.new",
        "Item": {
            "Type": "Episode",
            "SeriesName": "三体",
            "ProductionYear": 2024,
            "ParentIndexNumber": 1,
            "IndexNumber": 3,
            "Path": "/media/tv/三体 (2024)/Season 1/S01E03.strm",
            "ProviderIds": {"Tmdb": "114410"},
        },
    }
    event, err = svc.parse_media_event(emby_payload, "emby")
    assert err == ""
    assert event["media_type"] == "series"
    assert event["title"] == "三体"
    assert event["tmdb_id"] == "114410"
    assert event["episodes"] == ["S01E03"]

    ignored, err = svc.parse_media_event({"Event": "playback.start", "Item": {"Type": "Movie"}}, "emby")
    assert ignored is None
    assert "忽略" in err

    symedia_payload = {
        "event": "archive.completed",
        "media_type": "movie",
        "title": "沙丘2",
        "year": 2024,
        "tmdb_id": "693134",
        "p115_path": "/媒体库/电影/沙丘2 (2024)/Dune.2.mkv",
    }
    s_event, s_err = svc.parse_media_event(symedia_payload, "symedia")
    assert s_err == ""
    assert s_event["media_type"] == "movie"
    assert s_event["p115_path"] == "/媒体库/电影/沙丘2 (2024)/Dune.2.mkv"


def test_debounce_dedup_series_reuse_and_rate_limit(tmp_path):
    store = svc.AutoShareStore(str(tmp_path / "auto_share.db"))
    config = {
        "auto_share_115": {
            "enabled": True,
            "webhook_token": "tok",
            "path_map": "/media/movies:/媒体库/电影\n/media/tv:/媒体库/剧集",
            "debounce_seconds": 60,
            "series_debounce_seconds": 60,
            "min_interval_seconds": 60,
            "max_per_hour": 10,
            "max_per_day": 40,
            "series_rebuild_on_update": False,
            "tg_share_chat_id": "-1001",
            "tg_admin_chat_id": "999",
            "db_path": str(tmp_path / "auto_share.db"),
        }
    }

    # Two episodes arriving within debounce window merge into one pending event.
    r1 = svc.enqueue_webhook_event(
        config,
        {
            "Event": "library.new",
            "Item": {
                "Type": "Episode",
                "SeriesName": "Demo Show",
                "ParentIndexNumber": 1,
                "IndexNumber": 1,
                "Path": "/media/tv/Demo Show/Season 1/E01.strm",
                "ProviderIds": {"Tmdb": "100"},
            },
        },
        store=store,
        now_ts=1000,
    )
    r2 = svc.enqueue_webhook_event(
        config,
        {
            "Event": "library.new",
            "Item": {
                "Type": "Episode",
                "SeriesName": "Demo Show",
                "ParentIndexNumber": 1,
                "IndexNumber": 2,
                "Path": "/media/tv/Demo Show/Season 1/E02.strm",
                "ProviderIds": {"Tmdb": "100"},
            },
        },
        store=store,
        now_ts=1020,
    )
    assert r1["status"] == "queued"
    assert r2["event"]["episodes"] == ["S01E01", "S01E02"]
    assert r2["event"]["ready_at"] == 1080

    # Before debounce deadline -> idle.
    client = MagicMock()
    client.get_dir_id_by_path.return_value = {"success": True, "cid": "777", "path": "/媒体库/剧集/Demo Show"}
    client.create_share_link.return_value = {
        "success": True,
        "share_code": "sc1",
        "share_url": "https://115cdn.com/s/sc1?password=1234",
        "receive_code": "1234",
    }
    sent = []

    def fake_send(_cfg, _share_cfg, chat_id, text_html):
        sent.append((chat_id, text_html))
        return True, ""

    early = svc.process_due_events_once(config, store=store, client=client, send_fn=fake_send, now_ts=1050)
    assert early["processed"] == 0
    client.create_share_link.assert_not_called()

    # After debounce deadline -> creates one share link and notifies channel.
    first = svc.process_due_events_once(config, store=store, client=client, send_fn=fake_send, now_ts=1085)
    assert first["results"][0]["status"] == "shared"
    assert client.create_share_link.call_count == 1
    assert "S01E01、S01E02" in sent[-1][1]

    # Third episode later -> REUSES share link without calling create_share_link again!
    svc.enqueue_webhook_event(
        config,
        {
            "Event": "library.new",
            "Item": {
                "Type": "Episode",
                "SeriesName": "Demo Show",
                "ParentIndexNumber": 1,
                "IndexNumber": 3,
                "Path": "/media/tv/Demo Show/Season 1/E03.strm",
                "ProviderIds": {"Tmdb": "100"},
            },
        },
        store=store,
        now_ts=1090,
    )
    reused = svc.process_due_events_once(config, store=store, client=client, send_fn=fake_send, now_ts=1160)
    assert reused["results"][0]["status"] == "series_updated"
    assert client.create_share_link.call_count == 1
    assert "更新" in sent[-1][1]
    assert "https://115cdn.com/s/sc1?password=1234" in sent[-1][1]

    # New movie arriving within min_interval_seconds (1160 - 1085? Wait last share op was 1085; test at 1120).
    svc.enqueue_webhook_event(
        config,
        {
            "Event": "library.new",
            "Item": {
                "Type": "Movie",
                "Name": "Movie A",
                "Path": "/media/movies/Movie A/Movie.A.mkv",
                "ProviderIds": {"Tmdb": "200"},
            },
        },
        store=store,
        now_ts=1060,
    )
    limited = svc.process_due_events_once(config, store=store, client=client, send_fn=fake_send, now_ts=1125)
    assert limited["results"][0]["status"] == "rate_limited"
    assert client.create_share_link.call_count == 1


def test_risk_control_breaker_and_approval_flow(tmp_path):
    store = svc.AutoShareStore(str(tmp_path / "risk.db"))
    config = {
        "auto_share_115": {
            "enabled": True,
            "path_map": "/media/movies:/媒体库/电影",
            "debounce_seconds": 0,
            "min_interval_seconds": 10,
            "risk_pause_minutes": 60,
            "tg_share_chat_id": "-1001",
            "tg_admin_chat_id": "999",
            "db_path": str(tmp_path / "risk.db"),
        }
    }
    sent = []

    def fake_send(_cfg, _share_cfg, chat_id, text_html):
        sent.append((chat_id, text_html))
        return True, ""

    svc.enqueue_webhook_event(
        config,
        {"media_type": "movie", "title": "Risk Movie", "p115_cid": "333"},
        store=store,
        now_ts=2000,
    )
    risk_client = MagicMock()
    risk_client.create_share_link.return_value = {
        "success": False,
        "risk_control": True,
        "message": "需要验证码",
    }
    res = svc.process_due_events_once(config, store=store, client=risk_client, send_fn=fake_send, now_ts=2001)
    assert res["results"][0]["status"] == "risk_control"
    assert store.get_summary(now_ts=2010)["paused"] is True
    assert sent[-1][0] == "999"
    assert "熔断暂停" in sent[-1][1]

    # Subsequent runs stay paused until resume.
    paused_res = svc.process_due_events_once(config, store=store, client=risk_client, send_fn=fake_send, now_ts=2020)
    assert paused_res["status"] == "paused"

    # Resume + approval mode.
    svc.resume_auto_share(config, store=store)
    config["auto_share_115"]["require_approval"] = True
    ok_client = MagicMock()
    ok_client.create_share_link.return_value = {
        "success": True,
        "share_code": "okcode",
        "share_url": "https://115cdn.com/s/okcode",
        "receive_code": "",
    }
    queued_approval = svc.process_due_events_once(
        config, store=store, client=ok_client, send_fn=fake_send, now_ts=2100
    )
    assert queued_approval["results"][0]["status"] == "awaiting_approval"
    approvals = store.list_pending_approvals()
    assert len(approvals) == 1
    media_key = approvals[0]["media_key"]
    approved = svc.approve_pending_share(config, media_key, store=store, client=ok_client, send_fn=fake_send, now_ts=2110)
    assert approved["success"] is True
    assert store.list_pending_approvals() == []


def test_flask_webhook_multipart_and_auth_routes(tmp_path):
    state = {
        "auto_share_115": {
            "enabled": True,
            "webhook_token": "secret-tok",
            "path_map": "/media/movies:/媒体库/电影",
            "debounce_seconds": 30,
            "db_path": str(tmp_path / "web.db"),
        },
        "115_cookie": "UID=1",
    }
    app = Flask(__name__)
    fake_app_mod = types.SimpleNamespace(
        load_config=lambda: state,
        save_config=lambda cfg: state.update(cfg),
        login_required=lambda fn: fn,
        start_auto_share_115_scheduler=lambda: None,
        _get_115_cookie=lambda cfg: cfg.get("115_cookie", ""),
    )
    register_auto_share_routes(app, fake_app_mod)
    client = app.test_client()

    # Bad token -> 401.
    resp_401 = client.post("/api/v1/webhook/auto-share/emby?token=wrong", json={})
    assert resp_401.status_code == 401

    # Valid Emby multipart/form-data payload -> 202 queued.
    emby_json = json.dumps({
        "Event": "library.new",
        "Item": {
            "Type": "Movie",
            "Name": "测试电影",
            "ProductionYear": 2026,
            "Path": "/media/movies/测试电影 (2026)/test.mkv",
            "ProviderIds": {"Tmdb": "99999"},
        },
    })
    resp_202 = client.post(
        "/api/v1/webhook/auto-share/emby?token=secret-tok",
        data={"data": emby_json},
        content_type="multipart/form-data",
    )
    assert resp_202.status_code == 202
    assert resp_202.get_json()["status"] == "queued"

    status_resp = client.get("/api/auto-share/status")
    assert status_resp.status_code == 200
    status_data = status_resp.get_json()
    assert status_data["config"]["webhook_token"] == "***"
    assert status_data["runtime"]["pending_count"] == 1


def test_auto_share_page_renders_with_sidebar_link():
    import app.app as app_mod

    client = app_mod.app.test_client()
    with client.session_transaction() as sess:
        sess["logged_in"] = True
    resp = client.get("/auto_share")
    assert resp.status_code == 200
    html_text = resp.get_data(as_text=True)
    assert "自动发布资源" in html_text
    assert 'id="asApp"' in html_text
    assert "auto_share.js" in html_text
    assert "auto_share.css" in html_text
    assert "手动指定分享" in html_text
    assert "asSearchInput" in html_text



def test_search_emby_and_manual_share_create_and_resend(tmp_path):
    store = svc.AutoShareStore(str(tmp_path / "manual.db"))
    config = {
        "drama_calendar": {
            "emby_gap_fill": {
                "base_url": "http://127.0.0.1:8096",
                "api_key": "emby-key",
            }
        },
        "auto_share_115": {
            "enabled": True,
            "path_map": "/media/电视剧:/电视剧\n/media/电影:/电影",
            "debounce_seconds": 60,
            "min_interval_seconds": 10,
            "tg_bot_token": "tok",
            "tg_share_chat_id": "-1001",
            "db_path": str(tmp_path / "manual.db"),
        },
    }

    fake_resp = MagicMock()
    fake_resp.status_code = 200
    fake_resp.json.return_value = {
        "Items": [
            {
                "Id": "11",
                "Type": "Series",
                "Name": "三体",
                "ProductionYear": 2023,
                "Path": "/media/电视剧/国产剧/三体 (2023) {tmdb-114410}",
                "ProviderIds": {"Tmdb": "114410"},
            },
            {
                "Id": "12",
                "Type": "Movie",
                "Name": "私密影片",
                "ProductionYear": 2024,
                "Path": "/media/av/secret/a.mkv",
                "ProviderIds": {},
            },
        ]
    }
    search_res = svc.search_emby_media_for_share(
        config, "三体", store=store, get_fn=lambda *a, **kw: fake_resp
    )
    assert search_res["success"] is True
    assert len(search_res["items"]) == 2
    assert search_res["items"][0]["in_whitelist"] is True
    assert search_res["items"][0]["target_path"] == "/电视剧/国产剧/三体 (2023) {tmdb-114410}"
    assert search_res["items"][0]["already_shared"] is False
    assert search_res["items"][1]["in_whitelist"] is False

    sent = []

    def fake_send(_cfg, _share_cfg, chat_id, text_html):
        sent.append((chat_id, text_html))
        return True, ""

    fake_client = MagicMock()
    fake_client.get_dir_id_by_path.return_value = {"success": True, "cid": "8888", "path": "/电视剧/国产剧/三体 (2023) {tmdb-114410}"}
    fake_client.create_share_link.return_value = {
        "success": True,
        "share_code": "manualcode",
        "share_url": "https://115cdn.com/s/manualcode?password=abcd",
        "receive_code": "abcd",
    }

    # First manual share creates 115 link & posts to TG immediately (bypasses debounce & require_approval).
    first = svc.manual_share_media(
        config,
        {
            "media_type": "series",
            "title": "三体",
            "year": 2023,
            "tmdb_id": "114410",
            "local_path": "/media/电视剧/国产剧/三体 (2023) {tmdb-114410}",
        },
        store=store,
        client=fake_client,
        send_fn=fake_send,
        now_ts=3000,
    )
    assert first["success"] is True
    assert first["status"] == "shared"
    assert fake_client.create_share_link.call_count == 1
    assert len(sent) == 1

    # Search now reflects already_shared=True.
    search_after = svc.search_emby_media_for_share(
        config, "三体", store=store, get_fn=lambda *a, **kw: fake_resp
    )
    assert search_after["items"][0]["already_shared"] is True
    assert search_after["items"][0]["share_url"] == "https://115cdn.com/s/manualcode?password=abcd"

    # Second manual share resends existing link WITHOUT calling create_share_link!
    resent = svc.manual_share_media(
        config,
        {
            "media_key": "series:tmdb:114410",
            "media_type": "series",
            "title": "三体",
            "local_path": "/media/电视剧/国产剧/三体 (2023) {tmdb-114410}",
            "resend_if_exists": True,
        },
        store=store,
        client=fake_client,
        send_fn=fake_send,
        now_ts=3005,
    )
    assert resent["success"] is True
    assert resent["status"] == "resent"
    assert fake_client.create_share_link.call_count == 1
    assert len(sent) == 2

    # When paused by risk breaker, new manual create is blocked (resend still allowed).
    svc.pause_auto_share(config, minutes=60, reason="风控测试", store=store)
    blocked = svc.manual_share_media(
        config,
        {"media_type": "movie", "title": "新片", "p115_cid": "99999"},
        store=store,
        client=fake_client,
        send_fn=fake_send,
        now_ts=3010,
    )
    assert blocked["success"] is False
    assert blocked["status"] == "paused"


def test_rich_card_formatting_and_send_photo_fallback():
    event = {
        "media_type": "series",
        "title": "士兵荣耀",
        "year": 2026,
        "tmdb_id": "282894",
        "episodes": ["S01E02"],
        "meta": {
            "category": "国产剧",
            "genres": ["剧情"],
            "cast": ["陈永胜", "李昀锐", "周皓崎", "鹿骐", "冯满"],
            "overview": "本剧讲述了在陆军军事改革后，坦克兵韩甲亮和陆航飞行员陆一航的故事。",
            "specs": "4K HDR HEVC EAC3 2.0",
            "size_text": "2.80 GiB",
            "file_count": 1,
            "poster_item_id": "item-99",
        },
    }
    msg = svc._format_share_message(event, "https://115cdn.com/s/abc123?password=xy99", "xy99", include_overview=True)
    assert "<b>[剧集]: 士兵荣耀 (2026)</b>" in msg
    assert "<blockquote>4K HDR HEVC EAC3 2.0" in msg
    assert "大小：2.80 GiB</blockquote>" in msg
    assert "📂 分类：国产剧" in msg
    assert "🎭 类型：剧情" in msg
    assert "https://www.themoviedb.org/tv/282894" in msg
    assert "👥 主演：陈永胜, 李昀锐" in msg
    assert "📝 简介：" in msg
    assert "🔑 提取码：<code>xy99</code>" in msg

    config = {
        "drama_calendar": {"emby_gap_fill": {"base_url": "http://127.0.0.1:8096", "api_key": "k"}},
        "auto_share_115": {"include_poster": True, "tg_bot_token": "tok"},
    }
    img_resp = MagicMock()
    img_resp.status_code = 200
    img_resp.content = b"\xff\xd8\xfffakejpeg"
    img_resp.headers = {"Content-Type": "image/jpeg"}

    called = []
    def fake_post(url, **kwargs):
        called.append((url, kwargs))
        r = MagicMock()
        r.status_code = 200
        r.json.return_value = {"ok": True}
        return r

    ok, err = svc.send_telegram_card(
        config,
        config["auto_share_115"],
        "-1001",
        msg,
        poster_item_id="item-99",
        get_fn=lambda *a, **kw: img_resp,
        post_fn=fake_post,
    )
    assert ok is True and err == ""
    assert called[0][0].endswith("/sendPhoto")
    assert "photo" in called[0][1]["files"]


def test_series_episode_range_and_enrichment():
    assert svc._format_episode_ranges([(1, 1), (1, 2), (1, 3), (1, 5)]) == "S01E01-S01E03、S01E05（共 4 集）"
    assert svc._format_episode_ranges([(1, 2)]) == "S01E02"

    ep_resp = MagicMock()
    ep_resp.status_code = 200
    ep_resp.json.return_value = {
        "Items": [
            {
                "ParentIndexNumber": 1,
                "IndexNumber": 1,
                "MediaSources": [{"Size": 2 * 1024**3, "MediaStreams": [{"Type": "Video", "Width": 3840, "Codec": "hevc", "VideoRangeType": "HDR10"}, {"Type": "Audio", "Codec": "eac3", "Channels": 2}]}],
            },
            {
                "ParentIndexNumber": 1,
                "IndexNumber": 2,
                "MediaSources": [{"Size": 3 * 1024**3, "MediaStreams": [{"Type": "Video", "Width": 3840, "Codec": "hevc", "VideoRangeType": "HDR10"}, {"Type": "Audio", "Codec": "eac3", "Channels": 2}]}],
            },
        ]
    }
    config = {"drama_calendar": {"emby_gap_fill": {"base_url": "http://127.0.0.1:8096", "api_key": "k"}}}
    summary = svc._fetch_series_episode_summary(config, "series-1", get_fn=lambda *a, **kw: ep_resp)
    assert summary["episode_summary"] == "S01E01-S01E02（共 2 集）"
    assert summary["last_episode"] == "S01E02"
    assert summary["file_count"] == 2
    assert summary["size_text"] == "5.00 GiB"
    assert "4K" in summary["specs"] and "EAC3 2.0" in summary["specs"]

    msg = svc._format_share_message(
        {"media_type": "series", "title": "士兵荣耀", "year": 2026, "tmdb_id": "282894", "episodes": [], "meta": summary},
        "https://115cdn.com/s/test",
        "",
    )
    assert "已收录：S01E01-S01E02（共 2 集）" in msg
    assert "<blockquote>" in msg and "5.00 GiB" in msg


def test_filters_custom_template_and_share_record_actions(tmp_path):
    store = svc.AutoShareStore(str(tmp_path / "f4.db"))
    config = {
        "auto_share_115": {
            "enabled": True,
            "path_map": "/media/电影:/电影",
            "debounce_seconds": 0,
            "min_interval_seconds": 10,
            "filter_include_keywords": "4K,HDR",
            "filter_exclude_keywords": "预告",
            "filter_min_height": 1080,
            "footer_text": "#115资源 #测试",
            "custom_template": "<b>{title}{year_str}</b>\n{episodes}\n<a href=\"{share_url}\">链接</a>\n{footer}",
            "tg_bot_token": "tok",
            "tg_share_chat_id": "-1001",
            "db_path": str(tmp_path / "f4.db"),
        }
    }

    ok_f, reason = svc._check_auto_share_filters(
        config["auto_share_115"],
        {"title": "预告片 4K", "target_path": "/电影/预告片 4K", "meta": {"video_height": 2160}},
    )
    assert ok_f is False and "排除" in reason

    ok_f2, reason2 = svc._check_auto_share_filters(
        config["auto_share_115"],
        {"title": "普通电影", "target_path": "/电影/普通电影", "meta": {"video_height": 2160}},
    )
    assert ok_f2 is False and "包含" in reason2

    ok_f3, reason3 = svc._check_auto_share_filters(
        config["auto_share_115"],
        {"title": "沙丘 4K", "target_path": "/电影/沙丘 4K", "meta": {"video_height": 720}},
    )
    assert ok_f3 is False and "720p" in reason3

    ok_f4, _ = svc._check_auto_share_filters(
        config["auto_share_115"],
        {"title": "沙丘 4K", "target_path": "/电影/沙丘 4K", "meta": {"video_height": 2160}},
    )
    assert ok_f4 is True

    rendered = svc._format_share_message(
        {"media_type": "movie", "title": "沙丘", "year": 2024, "episodes": [], "meta": {}},
        "https://115cdn.com/s/xyz",
        "",
        custom_template=config["auto_share_115"]["custom_template"],
        footer_text=config["auto_share_115"]["footer_text"],
    )
    assert "<b>沙丘 (2024)</b>" in rendered
    assert "#115资源 #测试" in rendered

    store.upsert_share({
        "media_key": "movie:tmdb:555",
        "media_type": "movie",
        "title": "沙丘",
        "year": 2024,
        "tmdb_id": "555",
        "p115_cid": "111",
        "p115_path": "/电影/沙丘",
        "share_code": "xyz",
        "share_url": "https://115cdn.com/s/xyz",
        "receive_code": "",
        "last_episode": "",
    })
    sent = []
    resent = svc.resend_share_record(
        config, "movie:tmdb:555", store=store, send_fn=lambda *a: (sent.append(a[3]) or (True, ""))
    )
    assert resent["success"] is True and resent["status"] == "resent"
    assert len(sent) == 1

    deleted = svc.delete_share_record(config, "movie:tmdb:555", store=store)
    assert deleted["success"] is True
    assert store.get_share("movie:tmdb:555") is None


def test_emby_incremental_polling_baseline_and_new_items(tmp_path):
    store = svc.AutoShareStore(str(tmp_path / "poll.db"))
    config = {
        "drama_calendar": {
            "emby_gap_fill": {
                "base_url": "http://127.0.0.1:8096",
                "api_key": "emby-key",
            }
        },
        "auto_share_115": {
            "enabled": True,
            "path_map": "/media/电影:/电影\n/media/动漫:/动漫",
            "debounce_seconds": 30,
            "emby_poll_enabled": True,
            "emby_poll_interval_seconds": 60,
            "db_path": str(tmp_path / "poll.db"),
        },
    }

    batch1 = MagicMock()
    batch1.status_code = 200
    batch1.json.return_value = {
        "Items": [
            {
                "Id": "old-1",
                "Type": "Movie",
                "Name": "老电影",
                "DateCreated": "2026-12-30T02:00:00.0000000Z",
                "Path": "/media/电影/老电影/old.strm",
                "ProviderIds": {"Tmdb": "111"},
            }
        ]
    }
    r_init = svc.poll_emby_new_items_once(config, store=store, get_fn=lambda *a, **kw: batch1, now_ts=1000)
    assert r_init["status"] == "baseline_initialized"
    assert r_init["enqueued"] == 0
    assert store.get_summary(now_ts=1000)["pending_count"] == 0

    # Within interval -> skipped
    r_skip = svc.poll_emby_new_items_once(config, store=store, get_fn=lambda *a, **kw: batch1, now_ts=1030)
    assert r_skip["status"] == "interval_skip"

    # After interval: 1 new whitelisted movie + 1 new AV item (ignored) + 1 old item (already seen) + 1 equal-timestamp new episode
    batch2 = MagicMock()
    batch2.status_code = 200
    batch2.json.return_value = {
        "Items": [
            {
                "Id": "new-movie",
                "Type": "Movie",
                "Name": "一击3：最后一击",
                "DateCreated": "2026-12-30T02:15:43.0000000Z",
                "Path": "/media/电影/欧美电影/一击3/a.strm",
                "ProviderIds": {"Tmdb": "1607127"},
            },
            {
                "Id": "new-av",
                "Type": "Movie",
                "Name": "STARS-803",
                "DateCreated": "2026-12-30T02:15:43.0000000Z",
                "Path": "/media/光鸭/av/STARS-803/a.strm",
                "ProviderIds": {},
            },
            {
                "Id": "new-ep",
                "Type": "Episode",
                "SeriesName": "凡人修仙传",
                "SeriesId": "series-106449",
                "ParentIndexNumber": 1,
                "IndexNumber": 198,
                "DateCreated": "2026-12-30T02:00:00.0000000Z",
                "Path": "/media/动漫/国漫/凡人修仙传/Season 1/S01E198.strm",
                "ProviderIds": {"Tmdb": "106449"},
            },
            {
                "Id": "old-1",
                "Type": "Movie",
                "Name": "老电影",
                "DateCreated": "2026-12-30T02:00:00.0000000Z",
                "Path": "/media/电影/老电影/old.strm",
                "ProviderIds": {"Tmdb": "111"},
            },
        ]
    }
    r_next = svc.poll_emby_new_items_once(config, store=store, get_fn=lambda *a, **kw: batch2, now_ts=1070)
    assert r_next["status"] == "ok"
    assert r_next["enqueued"] == 2
    assert r_next["ignored"] == 1
    assert store.get_summary(now_ts=1070)["pending_count"] == 2

    # Repeat same batch -> nothing new enqueued
    r_dup = svc.poll_emby_new_items_once(config, store=store, get_fn=lambda *a, **kw: batch2, now_ts=1140)
    assert r_dup["status"] == "ok"
    assert r_dup["enqueued"] == 0


def test_air_date_filter_and_path_tmdb_extraction(tmp_path):
    # Path TMDB extraction fallback when Episode lacks ProviderIds.Tmdb
    ev, err = svc.parse_media_event(
        {
            "Event": "library.new",
            "Item": {
                "Type": "Episode",
                "SeriesName": "沧元图",
                "ParentIndexNumber": 3,
                "IndexNumber": 66,
                "Path": "/media/动漫/国漫/沧元图 (2023) {tmdb-229192}/Season 3/沧元图.S03E66.strm",
            },
        },
        "emby",
    )
    assert err == ""
    assert ev["tmdb_id"] == "229192"

    # Air-date filter: now = 2026-12-30T10:00:00Z (~1798624800)
    now_ts = int(svc._parse_emby_iso_ts("2026-12-30T10:00:00Z"))
    cfg = {"filter_max_air_age_days": 30}

    # Old backfilled episode (大主宰 S01E22, 2023-11-10) -> blocked
    ok1, reason1 = svc._check_auto_share_filters(
        cfg,
        {"title": "大主宰", "target_path": "/动漫/国漫/大主宰 (2023)", "premiere_date": "2023-11-10T00:00:00Z"},
        now_ts=now_ts,
    )
    assert ok1 is False and "30 天" in reason1

    # Recent episode (大主宰 S01E105, 2026-12-25) -> allowed
    ok2, _ = svc._check_auto_share_filters(
        cfg,
        {"title": "大主宰", "target_path": "/动漫/国漫/大主宰 (2023)", "premiere_date": "2026-12-25T00:00:00Z"},
        now_ts=now_ts,
    )
    assert ok2 is True

    # Missing PremiereDate with old folder year (沧元图 S03E66, 2023) -> blocked
    ok3, reason3 = svc._check_auto_share_filters(
        cfg,
        {"title": "沧元图", "target_path": "/动漫/国漫/沧元图 (2023) {tmdb-229192}", "premiere_date": ""},
        now_ts=now_ts,
    )
    assert ok3 is False and "2023" in reason3

    # Old movie (骨妹, 2017) with no PremiereDate -> blocked
    ok4, reason4 = svc._check_auto_share_filters(
        cfg,
        {"title": "骨妹", "year": 2017, "target_path": "/电影/港台电影/骨妹 (2017)", "premiere_date": ""},
        now_ts=now_ts,
    )
    assert ok4 is False and "2017" in reason4

    # Already-shared series receiving an old episode MUST be filtered before sending update notice
    store = svc.AutoShareStore(str(tmp_path / "age.db"))
    full_cfg = {
        "auto_share_115": {
            "enabled": True,
            "path_map": "/media/动漫:/动漫",
            "debounce_seconds": 0,
            "series_debounce_seconds": 0,
            "filter_max_air_age_days": 30,
            "tg_share_chat_id": "-1001",
            "db_path": str(tmp_path / "age.db"),
        }
    }
    store.upsert_share({
        "media_key": "series:tmdb:226045",
        "media_type": "series",
        "title": "大主宰",
        "year": 2023,
        "tmdb_id": "226045",
        "p115_cid": "111",
        "p115_path": "/动漫/国漫/大主宰 (2023) {tmdb-226045}",
        "share_code": "sc",
        "share_url": "https://115cdn.com/s/sc",
        "receive_code": "",
        "last_episode": "S01E105",
    })
    svc.enqueue_webhook_event(
        full_cfg,
        {
            "Event": "library.new",
            "Item": {
                "Type": "Episode",
                "SeriesName": "大主宰",
                "ParentIndexNumber": 1,
                "IndexNumber": 22,
                "PremiereDate": "2023-11-10T00:00:00Z",
                "Path": "/media/动漫/国漫/大主宰 (2023) {tmdb-226045}/Season 1/S01E22.strm",
            },
        },
        store=store,
        now_ts=now_ts,
    )
    sent = []
    res = svc.process_due_events_once(
        full_cfg, store=store, send_fn=lambda *a: (sent.append(a[3]) or (True, "")), now_ts=now_ts
    )
    assert res["results"][0]["status"] == "filtered"
    assert sent == []


def test_series_episode_summary_excludes_guangya_non_whitelist_copies():
    config = {
        "drama_calendar": {"emby_gap_fill": {"base_url": "http://127.0.0.1:8096", "api_key": "k"}},
        "auto_share_115": {"path_map": "/media/电视剧:/电视剧\n/media/电影:/电影"},
    }
    ep_resp = MagicMock()
    ep_resp.status_code = 200
    ep_resp.json.return_value = {
        "Items": [
            {
                "ParentIndexNumber": 1,
                "IndexNumber": 1,
                "Path": "/media/电视剧/国产剧/美顺与长生 (2026) {tmdb-286160}/Season 1/S01E01.strm",
                "MediaSources": [{"Size": 8 * 1024**3, "MediaStreams": [{"Type": "Video", "Width": 3840, "Codec": "hevc"}]}],
            },
            {
                "ParentIndexNumber": 1,
                "IndexNumber": 1,
                "Path": "/media/光鸭/电视剧/国产剧/美顺与长生 (2026) {tmdb-286160}/Season 1/S01E01.strm",
                "MediaSources": [{"Size": 12 * 1024**3, "MediaStreams": [{"Type": "Video", "Width": 3840, "Codec": "hevc"}]}],
            },
            {
                "ParentIndexNumber": 1,
                "IndexNumber": 7,
                "Path": "/media/光鸭/电视剧/国产剧/美顺与长生 (2026) {tmdb-286160}/Season 1/S01E07.strm",
                "MediaSources": [{"Size": 10 * 1024**3, "MediaStreams": [{"Type": "Video", "Width": 3840, "Codec": "hevc"}]}],
            },
        ]
    }
    summary = svc._fetch_series_episode_summary(
        config,
        "1298555",
        target_path="/电视剧/国产剧/美顺与长生 (2026) {tmdb-286160}",
        get_fn=lambda *a, **kw: ep_resp,
    )
    assert summary["file_count"] == 1
    assert summary["size_text"] == "8.00 GiB"
    assert summary["episode_summary"] == "S01E01"


def test_series_update_rebuilds_snapshot_share_and_cancels_old(tmp_path, monkeypatch):
    # Verify Client115.cancel_share_link calls share_update with action="cancel"
    monkeypatch.setattr("app.api_115.P115CLIENT_AVAILABLE", True)
    fake_p115 = _FakeP115Client()
    c115 = _make_client115(fake_p115)
    cancel_res = c115.cancel_share_link("oldcode1")
    assert cancel_res["success"] is True
    assert fake_p115.calls[-1] == ("share_update", {"share_code": "oldcode1", "action": "cancel"})

    store = svc.AutoShareStore(str(tmp_path / "rebuild.db"))
    config = {
        "auto_share_115": {
            "enabled": True,
            "path_map": "/media/电视剧:/电视剧",
            "debounce_seconds": 0,
            "series_debounce_seconds": 0,
            "series_rebuild_cooldown_seconds": 0,
            "min_interval_seconds": 10,
            "series_rebuild_on_update": True,
            "series_cancel_old_share": True,
            "tg_share_chat_id": "-1001",
            "db_path": str(tmp_path / "rebuild.db"),
        }
    }
    store.upsert_share({
        "media_key": "series:tmdb:286160",
        "media_type": "series",
        "title": "美顺与长生",
        "year": 2026,
        "tmdb_id": "286160",
        "p115_cid": "999",
        "p115_path": "/电视剧/国产剧/美顺与长生 (2026) {tmdb-286160}",
        "share_code": "oldcode1",
        "share_url": "https://115cdn.com/s/oldcode1",
        "receive_code": "0928",
        "last_episode": "S01E08",
    }, now_ts=1000)

    svc.enqueue_webhook_event(
        config,
        {
            "Event": "library.new",
            "Item": {
                "Type": "Episode",
                "SeriesName": "美顺与长生",
                "ParentIndexNumber": 1,
                "IndexNumber": 7,
                "Path": "/media/电视剧/国产剧/美顺与长生 (2026) {tmdb-286160}/Season 1/S01E07.strm",
            },
        },
        store=store,
        now_ts=1050,
    )
    client = MagicMock()
    client.create_share_link.return_value = {
        "success": True,
        "share_code": "newcode2",
        "share_url": "https://115cdn.com/s/newcode2?password=1234",
        "receive_code": "1234",
    }
    client.cancel_share_link.return_value = {"success": True, "share_code": "oldcode1"}
    sent = []
    res = svc.process_due_events_once(
        config,
        store=store,
        client=client,
        send_fn=lambda *a: (sent.append(a[3]) or (True, "")),
        now_ts=1060,
    )
    assert res["results"][0]["status"] == "series_rebuilt"
    client.create_share_link.assert_called_once()
    client.cancel_share_link.assert_called_once_with("oldcode1")
    updated = store.get_share("series:tmdb:286160")
    assert updated["share_code"] == "newcode2"
    assert "newcode2" in sent[0]
    assert "更新至 S01E07" in sent[0]


def test_series_debounce_and_rolling_merge(tmp_path):
    store = svc.AutoShareStore(str(tmp_path / "deb.db"))
    config = {
        "auto_share_115": {
            "enabled": True,
            "path_map": "/media/电视剧:/电视剧\n/media/电影:/电影",
            "debounce_seconds": 60,
            "series_debounce_seconds": 600,
            "db_path": str(tmp_path / "deb.db"),
        }
    }
    # Movie uses debounce_seconds=60
    r_mv = svc.enqueue_webhook_event(
        config,
        {"Event": "library.new", "Item": {"Type": "Movie", "Name": "电影A", "Path": "/media/电影/电影A (2026)/a.strm"}},
        store=store,
        now_ts=1000,
    )
    assert r_mv["event"]["ready_at"] == 1060

    # Series uses series_debounce_seconds=600 and rolls forward when E02 arrives
    r1 = svc.enqueue_webhook_event(
        config,
        {"Event": "library.new", "Item": {"Type": "Episode", "SeriesName": "剧B", "ParentIndexNumber": 1, "IndexNumber": 1, "Path": "/media/电视剧/剧B (2026)/Season 1/S01E01.strm"}},
        store=store,
        now_ts=1000,
    )
    assert r1["event"]["ready_at"] == 1600
    r2 = svc.enqueue_webhook_event(
        config,
        {"Event": "library.new", "Item": {"Type": "Episode", "SeriesName": "剧B", "ParentIndexNumber": 1, "IndexNumber": 2, "Path": "/media/电视剧/剧B (2026)/Season 1/S01E02.strm"}},
        store=store,
        now_ts=1200,
    )
    assert r2["event"]["ready_at"] == 1800
    assert r2["event"]["episodes"] == ["S01E01", "S01E02"]


def test_series_rebuild_cooldown_defers_and_batches(tmp_path):
    store = svc.AutoShareStore(str(tmp_path / "cool.db"))
    config = {
        "auto_share_115": {
            "enabled": True,
            "path_map": "/media/电视剧:/电视剧",
            "debounce_seconds": 0,
            "series_debounce_seconds": 0,
            "series_rebuild_cooldown_seconds": 1800,
            "min_interval_seconds": 10,
            "series_rebuild_on_update": True,
            "tg_share_chat_id": "-1001",
            "db_path": str(tmp_path / "cool.db"),
        }
    }
    store.upsert_share({
        "media_key": "series:tmdb:233970",
        "media_type": "series",
        "title": "广州风云",
        "year": 2026,
        "tmdb_id": "233970",
        "p115_cid": "111",
        "p115_path": "/电视剧/国产剧/广州风云 (2026) {tmdb-233970}",
        "share_code": "code1",
        "share_url": "https://115cdn.com/s/code1",
        "receive_code": "0928",
        "last_episode": "S01E33",
    }, now_ts=1000)
    for ep in (34, 35, 36):
        svc.enqueue_webhook_event(
            config,
            {"Event": "library.new", "Item": {"Type": "Episode", "SeriesName": "广州风云", "ParentIndexNumber": 1, "IndexNumber": ep, "Path": f"/media/电视剧/国产剧/广州风云 (2026) {{tmdb-233970}}/Season 1/S01E{ep:02d}.strm"}},
            store=store,
            now_ts=1100 + ep,
        )
    client = MagicMock()
    client.create_share_link.return_value = {
        "success": True,
        "share_code": "code2",
        "share_url": "https://115cdn.com/s/code2?password=0928",
        "receive_code": "0928",
    }
    sent = []
    res_early = svc.process_due_events_once(
        config, store=store, client=client, send_fn=lambda *a: (sent.append(a[3]) or (True, "")), now_ts=1500
    )
    assert res_early["results"][0]["status"] == "deferred_cooldown"
    client.create_share_link.assert_not_called()
    pending = store.list_due_pending_events(now_ts=1500, force_all=True)
    assert len(pending) == 1
    assert pending[0]["episodes"] == ["S01E34", "S01E35", "S01E36"]

    res_ready = svc.process_due_events_once(
        config, store=store, client=client, send_fn=lambda *a: (sent.append(a[3]) or (True, "")), now_ts=2805
    )
    assert res_ready["results"][0]["status"] == "series_rebuilt"
    client.create_share_link.assert_called_once()
    assert store.get_share("series:tmdb:233970")["last_episode"] == "S01E36"
    assert len(sent) == 1


def test_edit_telegram_card_and_in_place_rebuild(tmp_path, monkeypatch):

    assert svc.default_auto_share_115_config()["series_edit_recent_message"] is False
    assert svc.normalize_auto_share_115_config({})["series_edit_recent_message"] is False
    store = svc.AutoShareStore(str(tmp_path / "edit.db"))
    config = {
        "auto_share_115": {
            "enabled": True,
            "path_map": "/media/电视剧:/电视剧",
            "debounce_seconds": 0,
            "series_debounce_seconds": 0,
            "series_rebuild_cooldown_seconds": 0,
            "series_rebuild_on_update": True,
            "series_edit_recent_message": True,
            "series_edit_window_seconds": 7200,
            "tg_bot_token": "tok123",
            "tg_share_chat_id": "-1001",
            "include_poster": False,
            "db_path": str(tmp_path / "edit.db"),
        }
    }
    store.upsert_share({
        "media_key": "series:tmdb:233970",
        "media_type": "series",
        "title": "广州风云",
        "year": 2026,
        "tmdb_id": "233970",
        "p115_cid": "111",
        "p115_path": "/电视剧/国产剧/广州风云 (2026) {tmdb-233970}",
        "share_code": "code1",
        "share_url": "https://115cdn.com/s/code1",
        "receive_code": "0928",
        "last_episode": "S01E35",
    }, now_ts=1000)
    store.update_share_tg_message(
        "series:tmdb:233970", chat_id="-1001", message_id=777, is_photo=True, message_ts=1000
    )
    calls = []
    def fake_post(url, **kwargs):
        calls.append((url, kwargs.get("json")))
        resp = MagicMock()
        resp.status_code = 200
        resp.json.return_value = {"ok": True, "result": {"message_id": 777}}
        return resp
    monkeypatch.setattr(svc, "requests_post", fake_post)
    monkeypatch.setattr(svc, "_enrich_event_metadata_from_emby", lambda cfg, ev: ev)

    svc.enqueue_webhook_event(
        config,
        {"Event": "library.new", "Item": {"Type": "Episode", "SeriesName": "广州风云", "ParentIndexNumber": 1, "IndexNumber": 36, "Path": "/media/电视剧/国产剧/广州风云 (2026) {tmdb-233970}/Season 1/S01E36.strm"}},
        store=store,
        now_ts=1200,
    )
    client = MagicMock()
    client.create_share_link.return_value = {
        "success": True,
        "share_code": "code2",
        "share_url": "https://115cdn.com/s/code2?password=0928",
        "receive_code": "0928",
    }
    res = svc.process_due_events_once(config, store=store, client=client, now_ts=1300)
    assert res["results"][0]["status"] == "series_rebuilt"
    assert res["results"][0]["edited_in_place"] is True
    assert len(calls) == 1
    assert calls[0][0].endswith("/editMessageCaption")
    assert calls[0][1]["message_id"] == 777
    assert "code2" in calls[0][1]["caption"]


def test_poll_share_upgrades_detects_local_strm_mtime_and_skips_cloudnas(tmp_path):
    import os
    media_root = tmp_path / "media"
    show_dir = media_root / "电视剧" / "国产剧" / "广州风云 (2026) {tmdb-233970}" / "Season 1"
    show_dir.mkdir(parents=True)
    ep35 = show_dir / "广州风云.2026.S01E35.第35集.strm"
    ep36 = show_dir / "广州风云.2026.S01E36.第36集.strm"
    ep35.write_text("/CloudNAS/115open/dummy35.mkv", encoding="utf-8")
    ep36.write_text("/CloudNAS/115open/dummy36.mkv", encoding="utf-8")
    os.utime(ep35, (1000, 1000))
    os.utime(ep36, (1000, 1000))

    store = svc.AutoShareStore(str(tmp_path / "upg.db"))
    config = {
        "auto_share_115": {
            "enabled": True,
            "path_map": f"{media_root}/电视剧:/电视剧\n/CloudNAS/115open/电视剧:/电视剧",
            "series_debounce_seconds": 600,
            "series_rebuild_on_update": True,
            "detect_share_upgrades": True,
            "emby_poll_interval_seconds": 60,
            "db_path": str(tmp_path / "upg.db"),
        }
    }
    store.upsert_share({
        "media_key": "series:tmdb:233970",
        "media_type": "series",
        "title": "广州风云",
        "year": 2026,
        "tmdb_id": "233970",
        "p115_cid": "111",
        "p115_path": "/电视剧/国产剧/广州风云 (2026) {tmdb-233970}",
        "share_code": "code1",
        "share_url": "https://115cdn.com/s/code1",
        "receive_code": "0928",
        "last_episode": "S01E36",
    }, now_ts=1200)

    # First run sets baseline watermark only
    r0 = svc.poll_share_upgrades_once(config, store=store, now_ts=1300, force=True)
    assert r0["status"] == "baseline_initialized"
    assert r0["enqueued"] == 0

    # Simulate Symedia overwriting S01E35 and S01E36 .strm at 1500/1520
    os.utime(ep35, (1500, 1500))
    os.utime(ep36, (1520, 1520))
    r1 = svc.poll_share_upgrades_once(config, store=store, now_ts=1600, force=True)
    assert r1["status"] == "ok"
    assert r1["enqueued"] == 1
    pending = store.list_due_pending_events(now_ts=1600, force_all=True)
    assert len(pending) == 1
    assert pending[0]["episodes"] == ["S01E35", "S01E36"]
    assert pending[0]["ready_at"] == 2200

    # Next poll with unchanged mtime does NOT re-enqueue
    r2 = svc.poll_share_upgrades_once(config, store=store, now_ts=1700, force=True)
    assert r2["enqueued"] == 0


def test_message_shows_upgrade_episodes_and_series_status():
    ended_meta = svc._extract_rich_metadata({"Status": "Ended"}, "/电视剧/国产剧/雪中悍刀行 (2021)", "series")
    assert ended_meta["series_status"] == "已完结"
    cont_meta = svc._extract_rich_metadata({"Status": "Continuing"}, "/电视剧/国产剧/广州风云 (2026)", "series")
    assert cont_meta["series_status"] == "更新中"
    mv_meta = svc._extract_rich_metadata({"Status": "Ended"}, "/电影/测试 (2026)", "movie")
    assert "series_status" not in mv_meta

    upgrade_msg = svc._format_share_message(
        {
            "media_type": "series",
            "title": "广州风云",
            "year": 2026,
            "source": "strm_upgrade",
            "episodes": ["S01E35", "S01E36"],
            "meta": {"series_status": "更新中", "episode_summary": "S01E01-S01E36"},
        },
        "https://115cdn.com/s/test1",
        "0928",
        is_update=True,
    )
    assert "广州风云 (2026) · 更新中" in upgrade_msg
    assert "洗版：S01E35、S01E36" in upgrade_msg
    assert "已收录：S01E01-S01E36" in upgrade_msg

    ended_msg = svc._format_share_message(
        {
            "media_type": "series",
            "title": "雪中悍刀行",
            "year": 2021,
            "meta": {"series_status": "已完结", "episode_summary": "S01E01-S01E38"},
        },
        "https://115cdn.com/s/test2",
        "0928",
        is_update=False,
    )
    assert "雪中悍刀行 (2021) · 已完结" in ended_msg
    assert "已收录：S01E01-S01E38" in ended_msg


def test_series_rebuild_sends_new_then_deletes_old_message(tmp_path, monkeypatch):
    assert svc.default_auto_share_115_config()["series_delete_old_message"] is False
    store = svc.AutoShareStore(str(tmp_path / "delmsg.db"))
    config = {
        "auto_share_115": {
            "enabled": True,
            "path_map": "/media/电视剧:/电视剧",
            "debounce_seconds": 0,
            "series_debounce_seconds": 0,
            "series_rebuild_cooldown_seconds": 0,
            "series_rebuild_on_update": True,
            "series_edit_recent_message": False,
            "series_delete_old_message": True,
            "tg_bot_token": "tok123",
            "tg_share_chat_id": "-1001",
            "include_poster": False,
            "db_path": str(tmp_path / "delmsg.db"),
        }
    }
    store.upsert_share({
        "media_key": "series:tmdb:233970",
        "media_type": "series",
        "title": "广州风云",
        "year": 2026,
        "tmdb_id": "233970",
        "p115_cid": "111",
        "p115_path": "/电视剧/国产剧/广州风云 (2026) {tmdb-233970}",
        "share_code": "code1",
        "share_url": "https://115cdn.com/s/code1",
        "receive_code": "0928",
        "last_episode": "S01E35",
    }, now_ts=1000)
    store.update_share_tg_message(
        "series:tmdb:233970", chat_id="-1001", message_id=501, is_photo=False, message_ts=1000
    )

    calls = []
    def fake_post(url, **kwargs):
        calls.append((url.rsplit("/", 1)[-1], kwargs.get("json")))
        resp = MagicMock()
        resp.status_code = 200
        if url.endswith("/sendMessage"):
            resp.json.return_value = {"ok": True, "result": {"message_id": 502}}
        else:
            resp.json.return_value = {"ok": True, "result": True}
        return resp

    monkeypatch.setattr(svc, "requests_post", fake_post)
    monkeypatch.setattr(svc, "_enrich_event_metadata_from_emby", lambda cfg, ev: ev)
    svc.enqueue_webhook_event(
        config,
        {"Event": "library.new", "Item": {"Type": "Episode", "SeriesName": "广州风云", "ParentIndexNumber": 1, "IndexNumber": 36, "Path": "/media/电视剧/国产剧/广州风云 (2026) {tmdb-233970}/Season 1/S01E36.strm"}},
        store=store,
        now_ts=1100,
    )
    client = MagicMock()
    client.create_share_link.return_value = {
        "success": True,
        "share_code": "code2",
        "share_url": "https://115cdn.com/s/code2?password=0928",
        "receive_code": "0928",
    }
    res = svc.process_due_events_once(config, store=store, client=client, now_ts=1200)
    assert res["results"][0]["status"] == "series_rebuilt"
    assert res["results"][0]["edited_in_place"] is False
    assert res["results"][0]["old_msg_deleted"] is True
    # Order MUST be sendMessage first (for downstream TG monitors), then deleteMessage old
    assert [c[0] for c in calls] == ["sendMessage", "deleteMessage"]
    assert calls[1][1] == {"chat_id": "-1001", "message_id": 501}
    assert store.get_share("series:tmdb:233970")["tg_message_id"] == 502
