# -*- coding: utf-8 -*-
"""播放代理深度优化回归测试（配置保留/入口校验/416/Body 边界/缓存一致性/原子落盘/模板契约）。"""

import io
import json
import os
import re
import time
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pytest

from app import play_proxy
from app.services import play_proxy_accounts, play_proxy_http


@pytest.fixture()
def client(tmp_path, monkeypatch):
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir()
    monkeypatch.setenv("CONFIG_DIR", str(cfg_dir))
    monkeypatch.setenv("TG_CONFIG_DIR", str(cfg_dir))
    import app.app as appmod
    monkeypatch.setattr(appmod, "CONFIG_FILE", str(cfg_dir / "config.json"))
    monkeypatch.setattr(play_proxy, "PLAY_DIR_CID_FILE", str(cfg_dir / "play_dir_cid_cache.json"))
    monkeypatch.setattr(play_proxy, "PLAY_COPIES_FILE", str(cfg_dir / "play_copies.json"))
    monkeypatch.setattr(play_proxy, "PLAY_ACCESS_FILE", str(cfg_dir / "play_proxy_access.json"))
    monkeypatch.setattr(play_proxy, "ACTIVE_PLAYS_FILE", str(cfg_dir / "play_proxy_active.json"))
    from app.app import app
    app.testing = True
    c = app.test_client()
    with c.session_transaction() as s:
        s["logged_in"] = True
    return c


def test_config_preserves_log_level_slow_cache_and_safe_code(client):
    first = {
        "config": {
            "enabled": True,
            "log_level": "WARNING",
            "guangya_slow_cache_seconds": 600,
            "accounts_115": [
                {"name": "主号", "cookie": "UID=abc;", "safe_code": "123456", "play_copy_dir": "RediaPlay"}
            ],
            "emby_servers": [
                {"name": "emby1", "host": "http://emby:8096", "api_key": "k", "proxy_port": 0, "switch": True}
            ],
        }
    }
    r1 = client.post("/api/playback_proxy/config", json=first)
    assert r1.status_code == 200 and r1.get_json()["success"] is True

    # 第二次保存不传 log_level、guangya_slow_cache_seconds、safe_code，应全部保留
    second = {
        "config": {
            "enabled": True,
            "accounts_115": [
                {"name": "主号", "cookie": "", "play_copy_dir": "RediaPlay"}
            ],
            "emby_servers": [
                {"name": "emby1", "host": "http://emby:8096", "api_key": "k", "proxy_port": 0, "switch": True}
            ],
        }
    }
    r2 = client.post("/api/playback_proxy/config", json=second)
    assert r2.status_code == 200 and r2.get_json()["success"] is True

    saved = play_proxy.load_playback_config()
    assert saved["log_level"] == "WARNING"
    assert saved["guangya_slow_cache_seconds"] == 600
    assert saved["accounts_115"][0]["safe_code"] == "123456"
    assert saved["accounts_115"][0]["cookie"] == "UID=abc;"

    # 显式传入合法 log_level 可更新
    third = json.loads(json.dumps(second))
    third["config"]["log_level"] = "DEBUG"
    r3 = client.post("/api/playback_proxy/config", json=third)
    assert r3.status_code == 200
    assert play_proxy.load_playback_config()["log_level"] == "DEBUG"


@pytest.mark.parametrize(
    "servers, expected_msg",
    [
        ([{"name": "a", "host": "http://emby:8096", "proxy_port": 70000}], "有效范围"),
        ([{"name": "a", "host": "http://emby:8096", "proxy_port": -1}], "有效范围"),
        ([{"name": "a", "host": "http://emby:8096", "proxy_port": "abc"}], "无效的代理端口"),
        (
            [
                {"name": "a", "host": "http://emby:8096", "proxy_port": 8097},
                {"name": "b", "host": "http://emby2:8096", "proxy_port": 8097},
            ],
            "端口重复",
        ),
        (
            [
                {"name": "dup", "host": "http://emby:8096", "proxy_port": 0},
                {"name": "dup", "host": "http://emby2:8096", "proxy_port": 0},
            ],
            "名称重复",
        ),
    ],
)
def test_emby_server_validation_rejects_bad_ports_and_duplicates(client, servers, expected_msg):
    r = client.post("/api/playback_proxy/config", json={"config": {"enabled": False, "emby_servers": servers}})
    assert r.status_code == 400
    assert expected_msg in r.get_json()["message"]


def test_mounted_stream_file_range_416_returns_416_not_500(client):
    fake_mgr = Mock()
    fake_mgr.config = {"enabled": True}
    fake_mgr.get_server_conf.return_value = {"name": "emby1", "switch": True}
    stream_416 = {
        "type": "stream_file",
        "status": 416,
        "headers": [("Content-Range", "bytes */1024")],
        "path": None,
    }
    with patch.object(play_proxy, "get_manager", return_value=fake_mgr), \
         patch.object(play_proxy, "handle_emby_request", return_value=stream_416):
        resp = client.get("/playproxy/emby1/emby/videos/123/stream.mkv")
    assert resp.status_code == 416
    assert resp.headers.get("Content-Range") == "bytes */1024"


def test_handle_emby_request_uses_constant_time_token_compare():
    mgr = Mock()
    server_conf = {"name": "s", "token": "secret-tok", "host": "http://emby:8096", "switch": True}
    with patch.object(play_proxy_http.hmac, "compare_digest", wraps=play_proxy_http.hmac.compare_digest) as cmp_mock:
        res = play_proxy_http.handle_emby_request(
            mgr, server_conf, "GET", "/emby/System/Info?token=wrong", {},
        )
    assert res["type"] == "error" and res["status"] == 403
    cmp_mock.assert_called_once_with("wrong", "secret-tok")


def test_proxy_handler_rejects_invalid_or_oversized_content_length():
    def _make_handler(content_length_value):
        handler = play_proxy_http._EmbyProxyRequestHandler.__new__(play_proxy_http._EmbyProxyRequestHandler)
        handler.headers = {"Content-Length": content_length_value}
        handler.rfile = io.BytesIO(b"")
        handler.close_connection = False
        handler.errors = []
        handler.send_error = lambda status, msg=None: handler.errors.append((status, msg))
        return handler

    h_bad = _make_handler("not-a-number")
    h_bad._handle()
    assert h_bad.errors and h_bad.errors[0][0] == 400
    assert h_bad.close_connection is True

    h_neg = _make_handler("-5")
    h_neg._handle()
    assert h_neg.errors and h_neg.errors[0][0] == 400

    h_big = _make_handler(str(play_proxy_http._MAX_PROXY_REQUEST_BODY_BYTES + 1))
    h_big._handle()
    assert h_big.errors and h_big.errors[0][0] == 413
    assert h_big.close_connection is True


def test_access_api_computes_trend_from_full_buffer_even_with_small_limit(client):
    now = time.time()
    sample_records = [
        {"ts": now - 10, "entry": "e", "user": "u1", "item_id": "1", "item_name": "m1", "action": "302直链", "account": "a1", "ip": "127.0.0.1", "count": 1},
        {"ts": now - 20, "entry": "e", "user": "u2", "item_id": "2", "item_name": "m2", "action": "302直链", "account": "a2", "ip": "127.0.0.1", "count": 2},
        {"ts": now - 30, "entry": "e", "user": "u3", "item_id": "3", "item_name": "m3", "action": "透传反代", "account": "", "ip": "127.0.0.1", "count": 1},
    ]
    fake_mgr = Mock()
    fake_mgr.access_log.recent.return_value = sample_records
    fake_mgr.playing_sessions.return_value = []
    with patch.object(play_proxy, "get_manager", return_value=fake_mgr), \
         patch.object(play_proxy, "resolve_ip_geo", return_value={"127.0.0.1": {"region": "局域网", "isp": ""}}):
        resp = client.get("/api/playback_proxy/access?limit=1")
    assert resp.status_code == 200
    data = resp.get_json()
    assert len(data["access"]) == 1
    assert data["trend"]["account_totals"] == {"a1": 1, "a2": 2}
    assert data["trend"]["total_other"] == 1


def test_clean_play_copies_clears_dir_synced_cache():
    mgr = play_proxy.PlayProxyManager.__new__(play_proxy.PlayProxyManager)
    mgr.registry = Mock()
    mgr.registry.take_account_records.return_value = [{"file_id": "101", "name": "demo.mkv", "added_at": 0}]
    mgr._stop_event = None
    copy_cache = play_proxy._TTLCache()
    copy_cache.set(("cid", "demo.mkv", 0), {"pickcode": "pc"}, 600)
    synced_cache = play_proxy._TTLCache()
    synced_cache.set("cid", True, 120)

    account = SimpleNamespace(
        name="sub1",
        play_copy_dir="RediaPlay",
        client=Mock(),
        _play_copy_cache=copy_cache,
        _play_copy_dir_synced=synced_cache,
    )
    account.client.delete_items.return_value = {"success": True}

    res = mgr.clean_play_copies(account, include_recent=True, scan_dir=False)
    assert res["deleted"] == 1
    assert copy_cache.stats()["entries"] == 0
    assert synced_cache.stats()["entries"] == 0


def test_atomic_saves_leave_no_tmp_files(tmp_path):
    dir_store = play_proxy_accounts._DirCidStore(str(tmp_path / "dir_cid.json"))
    dir_store.set("acc1", "movies/a", "999")

    registry = play_proxy_accounts.PlayCopyRegistry(str(tmp_path / "copies.json"))
    registry.add("acc1", "f1", "a.mkv")

    access = play_proxy_accounts.PlayAccessLog(str(tmp_path / "access.json"), max_entries=10)
    access.record("emby1", "tok", "alice", "UA", "127.0.0.1", "1", "Movie", "302直链", "acc1")

    acc123 = play_proxy_accounts.PlayAccount123("c123", {"username": "u", "password": "p"})
    acc123._token_dir = str(tmp_path / "123_token")
    acc123._token_file = os.path.join(acc123._token_dir, "u.json")
    acc123._token = "t"
    acc123._token_expire_ts = time.time() + 3600
    acc123._save_token()

    mgr = play_proxy.PlayProxyManager.__new__(play_proxy.PlayProxyManager)
    mgr._active_plays_lock = play_proxy.threading.Lock()
    mgr._active_plays = {("dev", "1"): {"account": "acc1", "server": "e1", "ts": time.time()}}
    mgr._active_plays_file = str(tmp_path / "active.json")
    mgr._save_active_plays()

    for root, _dirs, files in os.walk(tmp_path):
        assert not any(".tmp" in name for name in files), f"leftover tmp in {root}: {files}"


def test_playback_proxy_template_contracts(client):
    resp = client.get("/playback_proxy")
    assert resp.status_code == 200
    html = resp.get_data(as_text=True)
    assert "pages/playback_proxy.js" in html
    assert "pages/playback_proxy.css" in html
    assert "/play_proxy_log" in html
    assert 'id="ppLogLevel"' in html
    assert 'id="accessSearch"' in html
    assert "acc-clean-copies" in html
    assert "srv-copy-entry" in html
    assert "pp-overview-row" in html
    assert "col-lg-6" in html
    assert "pp-kpi-grid" in html
    assert "pp-status-strip" in html
    assert 'id="accessTrendYAxis"' in html
    assert 'id="trendSummary"' in html
    assert 'id="donutAccounts"' not in html
    assert 'id="donutServers"' not in html
    assert "pp-server-card" in html
    assert "pp-srv-head" in html
    assert "pp-srv-fields" in html
    assert "pp-srv-routes" in html
    assert "srv-title-display" in html
    assert "pp-entity-card is-cloud-115" in html
    assert "pp-entity-card is-cloud-123" in html
    assert "pp-entity-card is-cloud-guangya" in html
    assert "pp-config-body" in html
    assert "pp-help-btn" in html
    assert 'data-bs-toggle="popover"' in html
    assert 'for="ppPrewarmPlaybackInfo"' not in html
    assert 'for="ppRemoteBlockPrimary"' not in html
    assert 'id="ppCrossSourceFailover"' in html

    js_path = os.path.join(
        os.path.dirname(os.path.dirname(__file__)),
        "app",
        "static",
        "pages",
        "playback_proxy.js",
    )
    with open(js_path, encoding="utf-8") as fh:
        js = fh.read()
    assert "function formatCloudLabel" in js
    assert "raw.toLowerCase() === 'guangya') return '光鸭'" in js
    assert "function cloudToneClass" in js
    assert "data-mode=" in js
    assert "pp-flow-start" not in js
    assert "btnOverviewCleanCopies" in js
    assert "待清理 ${st.play_copies.length}" not in js

    inline_js = [
        m.group(0)
        for m in re.finditer(r"<script\b([^>]*)>(.*?)</script>", html, flags=re.IGNORECASE | re.DOTALL)
        if "src=" not in m.group(1).lower()
        and 'type="application/json"' not in m.group(1).lower()
        and m.group(2).strip()
    ]
    assert all("mountFlowBuilder" not in s and "loadAccess" not in s for s in inline_js)


def test_cross_source_failover_config_roundtrip(client, monkeypatch):
    monkeypatch.setattr(play_proxy, "get_manager", lambda: SimpleNamespace(reload=lambda: None))

    resp = client.post(
        "/api/playback_proxy/config",
        json={"config": {"enabled": True, "cross_source_failover": True, "emby_servers": []}},
    )
    assert resp.status_code == 200
    assert resp.get_json()["success"] is True

    get_resp = client.get("/api/playback_proxy/config")
    assert get_resp.status_code == 200
    assert get_resp.get_json()["config"]["cross_source_failover"] is True

    # 省略字段时保留既有值，不静默重置回 False
    resp2 = client.post(
        "/api/playback_proxy/config",
        json={"config": {"enabled": True, "emby_servers": []}},
    )
    assert resp2.status_code == 200
    get_resp2 = client.get("/api/playback_proxy/config")
    assert get_resp2.get_json()["config"]["cross_source_failover"] is True


def test_cross_source_failover_disabled_by_default_and_switches_when_enabled(monkeypatch):
    srv = {
        "name": "emby1",
        "host": "http://emby:8096",
        "api_key": "k",
        "filepath_mapping": (
            "/CloudNAS/115open/ => 小号\n"
            "/CloudNAS/光鸭云盘/ => 光鸭\n"
        ),
    }
    sources = [
        ("ms-115", "/CloudNAS/115open/Movie/A.mkv"),
        ("ms-gy", "/CloudNAS/光鸭云盘/Movie/A.mkv"),
    ]
    monkeypatch.setattr(
        play_proxy_accounts.EmbyClient,
        "item_media_sources",
        lambda self, item_id, media_source_id="": list(sources),
    )

    mgr = play_proxy.PlayProxyManager.__new__(play_proxy.PlayProxyManager)
    mgr.config = {"cross_source_failover": False}
    mgr._item_path_cache = play_proxy._TTLCache()
    mgr._inflight_lock = play_proxy.threading.Lock()
    mgr._inflight_resolves = {}
    mgr._item_path_cache.set("item:http://emby:8096:100:ms-115", sources[0][1], 600)

    def fake_resolve_acct(src_names, play_names, remainder, ua, meta=None, **_kw):
        if src_names == ["小号"]:
            if meta is not None:
                meta["remote_blocked"] = True
                meta["account"] = "小号"
            return None
        if meta is not None:
            meta["account"] = "光鸭(光鸭)"
        return "https://gy.example/A.mkv"

    mgr._resolve_account_url = fake_resolve_acct

    # 关闭时：主源失败直接返回 None，保留 remote_blocked
    meta_off = {}
    assert mgr.resolve_play_url(srv, "100", "UA", meta=meta_off, media_source_id="ms-115") is None
    assert meta_off.get("remote_blocked") is True

    # 开启时：主源失败/拦截后自动切到光鸭并标注 [容灾]，清除 remote_blocked
    mgr.config["cross_source_failover"] = True
    meta_on = {}
    url = mgr.resolve_play_url(srv, "100", "UA", meta=meta_on, media_source_id="ms-115")
    assert url == "https://gy.example/A.mkv"
    assert meta_on["account"] == "光鸭(光鸭)[容灾]"
    assert not meta_on.get("remote_blocked")
    assert meta_on["failover_from"] == "/CloudNAS/115open/Movie/A.mkv"

    # 开启但全部备源也失败时：保留主源 remote_blocked 以继续触发 503 保护
    def all_fail(src_names, play_names, remainder, ua, meta=None, **_kw):
        if src_names == ["小号"] and meta is not None:
            meta["remote_blocked"] = True
            meta["account"] = "小号"
        return None

    mgr._resolve_account_url = all_fail
    meta_all_fail = {}
    assert mgr.resolve_play_url(srv, "100", "UA", meta=meta_all_fail, media_source_id="ms-115") is None
    assert meta_all_fail.get("remote_blocked") is True


def test_prime_item_paths_caches_all_media_sources():
    mgr = play_proxy.PlayProxyManager.__new__(play_proxy.PlayProxyManager)
    mgr.config = {}
    mgr._item_path_cache = play_proxy._TTLCache()
    srv = {"name": "emby1", "host": "http://emby:8096", "api_key": "k"}
    payload = (
        b'{"MediaSources":['
        b'{"Id":"ms-1","Path":"/CloudNAS/115open/Show/E01.mkv"},'
        b'{"Id":"ms-2","Path":"/CloudNAS/\\u5149\\u9e2d\\u4e91\\u76d8/Show/E01.mkv"}'
        b']}'
    )
    ms_id, path = mgr.prime_item_paths_from_playback_info(srv, "77", payload, preferred_ms_id="ms-2")
    assert ms_id == "ms-2"
    assert path == "/CloudNAS/光鸭云盘/Show/E01.mkv"
    cached_sources = mgr._item_path_cache.get("item_sources:http://emby:8096:77")
    assert cached_sources == [
        ("ms-1", "/CloudNAS/115open/Show/E01.mkv"),
        ("ms-2", "/CloudNAS/光鸭云盘/Show/E01.mkv"),
    ]
