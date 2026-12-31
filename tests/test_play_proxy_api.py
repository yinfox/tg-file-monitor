# -*- coding: utf-8 -*-
"""播放代理 Web API 回归测试（保存/读取/日志接口）。"""

import json
import os

import pytest


@pytest.fixture()
def client(tmp_path, monkeypatch):
    cfg_dir = tmp_path / "config"
    cfg_dir.mkdir()
    monkeypatch.setenv("CONFIG_DIR", str(cfg_dir))
    monkeypatch.setenv("TG_CONFIG_DIR", str(cfg_dir))
    import app.app as appmod
    # app.app 可能已被其他测试模块提前 import，模块级 CONFIG_FILE 已绑定旧路径，直接打补丁
    monkeypatch.setattr(appmod, "CONFIG_FILE", str(cfg_dir / "config.json"))
    from app.app import app
    app.testing = True
    c = app.test_client()
    with c.session_transaction() as s:
        s["logged_in"] = True
    return c


_PAYLOAD = {
    "config": {
        "enabled": True,
        "url_cache_expire": 1800,
        "accounts_115": [
            {"name": "主号", "cookie": "UID=x;", "play_copy_dir": "RediaPlay",
             "auto_delete": True, "auto_delete_hour": 3, "auto_delete_minute": 30}
        ],
        "emby_servers": [
            {"name": "小号", "host": "http://emby:8096", "api_key": "k", "proxy_port": 0,
             "token": "", "filepath_mapping": "/CloudNAS/115open/ => 主号 >> 小号", "switch": True}
        ],
    }
}


def test_save_and_read_back(client):
    r = client.post("/api/playback_proxy/config", json=_PAYLOAD)
    assert r.status_code == 200
    assert r.get_json()["success"] is True

    r2 = client.get("/api/playback_proxy/config")
    data = r2.get_json()
    assert data["success"] is True
    cfg = data["config"]
    assert cfg["enabled"] is True
    assert cfg["accounts_115"][0]["name"] == "主号"
    assert "cookie" not in cfg["accounts_115"][0]  # cookie 不回显
    assert cfg["emby_servers"][0]["proxy_port"] == 0
    assert cfg["emby_servers"][0]["filepath_mapping"].startswith("/CloudNAS")


def test_save_reject_port_5001(client):
    payload = json.loads(json.dumps(_PAYLOAD))
    payload["config"]["emby_servers"][0]["proxy_port"] = 5001
    r = client.post("/api/playback_proxy/config", json=payload)
    assert r.status_code == 400


def test_cookie_kept_when_blank(client):
    client.post("/api/playback_proxy/config", json=_PAYLOAD)
    payload = json.loads(json.dumps(_PAYLOAD))
    payload["config"]["accounts_115"][0]["cookie"] = ""  # 留空 = 保留旧值
    r = client.post("/api/playback_proxy/config", json=payload)
    assert r.get_json()["success"] is True
    # 直接读 config.json 验证旧 cookie 还在
    from app import play_proxy
    cfg = play_proxy.load_playback_config()
    assert cfg["accounts_115"][0]["cookie"] == "UID=x;"


def test_logs_endpoint(client):
    r = client.get("/api/playback_proxy/logs")
    assert r.status_code == 200
    assert r.get_json()["success"] is True


def test_status_endpoint(client):
    r = client.get("/api/playback_proxy/status")
    assert r.status_code == 200
    assert r.get_json()["success"] is True


def test_remote_risk_control_config_roundtrip(client):
    # 默认 GET 补全方案 C 默认值
    r0 = client.get("/api/playback_proxy/config")
    cfg0 = r0.get_json()["config"]
    assert cfg0["remote_block_primary_fallback"] is True
    assert cfg0["remote_max_ips_per_account"] == 0
    assert cfg0["remote_local_cidrs"] == ""

    # 保存自定义值并读回校验
    payload = json.loads(json.dumps(_PAYLOAD))
    payload["config"]["remote_block_primary_fallback"] = False
    payload["config"]["remote_max_ips_per_account"] = 2
    payload["config"]["remote_local_cidrs"] = "100.64.0.0/10, 1.2.3.4"
    r1 = client.post("/api/playback_proxy/config", json=payload)
    assert r1.status_code == 200
    assert r1.get_json()["success"] is True

    r2 = client.get("/api/playback_proxy/config")
    cfg2 = r2.get_json()["config"]
    assert cfg2["remote_block_primary_fallback"] is False
    assert cfg2["remote_max_ips_per_account"] == 2
    assert cfg2["remote_local_cidrs"] == "100.64.0.0/10, 1.2.3.4"


def test_prewarm_switches_config_roundtrip(client, monkeypatch):
    monkeypatch.delenv("PLAY_PROXY_PREWARM_PLAYBACK_INFO", raising=False)
    monkeypatch.delenv("PLAY_PROXY_PREWARM_NEXT_EPISODE", raising=False)
    # 默认两项起播预热开关均开启
    cfg0 = client.get("/api/playback_proxy/config").get_json()["config"]
    assert cfg0["prewarm_playback_info"] is True
    assert cfg0["prewarm_next_episode"] is True

    # WebUI 关闭后保存并读回
    payload = json.loads(json.dumps(_PAYLOAD))
    payload["config"]["prewarm_playback_info"] = False
    payload["config"]["prewarm_next_episode"] = False
    r1 = client.post("/api/playback_proxy/config", json=payload)
    assert r1.status_code == 200 and r1.get_json()["success"] is True
    cfg1 = client.get("/api/playback_proxy/config").get_json()["config"]
    assert cfg1["prewarm_playback_info"] is False
    assert cfg1["prewarm_next_episode"] is False

    # 再次打开起播预热并读回
    payload2 = json.loads(json.dumps(_PAYLOAD))
    payload2["config"]["prewarm_playback_info"] = True
    payload2["config"]["prewarm_next_episode"] = False
    r2 = client.post("/api/playback_proxy/config", json=payload2)
    assert r2.get_json()["success"] is True
    cfg2 = client.get("/api/playback_proxy/config").get_json()["config"]
    assert cfg2["prewarm_playback_info"] is True
    assert cfg2["prewarm_next_episode"] is False


def test_blocked_clients_config_roundtrip_and_preserve(client):
    cfg0 = client.get("/api/playback_proxy/config").get_json()["config"]
    assert cfg0["blocked_clients"] == ""

    payload = json.loads(json.dumps(_PAYLOAD))
    payload["config"]["blocked_clients"] = "Hills, Infuse"
    r1 = client.post("/api/playback_proxy/config", json=payload)
    assert r1.status_code == 200 and r1.get_json()["success"] is True

    cfg1 = client.get("/api/playback_proxy/config").get_json()["config"]
    assert cfg1["blocked_clients"] == "Hills, Infuse"

    # 旧版前端未传 blocked_clients 时保留原值，避免误清空
    payload2 = json.loads(json.dumps(_PAYLOAD))
    assert "blocked_clients" not in payload2["config"]
    r2 = client.post("/api/playback_proxy/config", json=payload2)
    assert r2.status_code == 200 and r2.get_json()["success"] is True
    cfg2 = client.get("/api/playback_proxy/config").get_json()["config"]
    assert cfg2["blocked_clients"] == "Hills, Infuse"
