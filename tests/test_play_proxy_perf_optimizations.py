import threading
import time
from unittest.mock import MagicMock, patch

from app import play_proxy as pp


def test_parse_filepath_mapping_uses_cache_and_returns_fresh_lists():
    pp._parse_filepath_mapping_cached.cache_clear()
    mapping = "/CloudNAS/115open/ => 小号@5 > 主号\n/CloudNAS/guangya/ => 光鸭"
    first = pp.parse_filepath_mapping(mapping)
    second = pp.parse_filepath_mapping(mapping)
    assert first == second
    assert first is not second
    # Mutating caller's returned list must not corrupt the LRU cache
    first[0][1].append("mutated")
    third = pp.parse_filepath_mapping(mapping)
    assert "mutated" not in third[0][1]
    assert pp._parse_filepath_mapping_cached.cache_info().hits >= 2


def test_get_emby_sessions_singleflight_coalesces_concurrent_calls():
    mgr = pp.PlayProxyManager.__new__(pp.PlayProxyManager)
    mgr._sessions_cache = {}
    mgr._sessions_lock = threading.Lock()
    mgr._sessions_inflight = {}

    call_count = 0
    gate = threading.Event()

    def slow_get(url, **kwargs):
        nonlocal call_count
        call_count += 1
        gate.wait(timeout=2)
        resp = MagicMock(status_code=200)
        resp.json.return_value = [{"DeviceId": "d1", "NowPlayingItem": {"Id": "item1"}}]
        return resp

    results = []
    with patch.object(pp, "_http_get", side_effect=slow_get):
        threads = [
            threading.Thread(target=lambda: results.append(mgr._get_emby_sessions("http://emby:8096", "k")))
            for _ in range(5)
        ]
        for t in threads:
            t.start()
        time.sleep(0.05)
        gate.set()
        for t in threads:
            t.join(timeout=5)

    assert call_count == 1
    assert len(results) == 5
    assert all(r and r[0]["DeviceId"] == "d1" for r in results)


def test_status_does_not_hold_manager_lock_during_emby_session_fetch():
    mgr = pp.PlayProxyManager.__new__(pp.PlayProxyManager)
    mgr._lock = threading.Lock()
    mgr._servers = {}
    mgr._accounts = {}
    mgr._url_cache = pp._TTLCache()
    mgr.registry = MagicMock()
    mgr.registry.all.return_value = []
    mgr.config = {
        "enabled": True,
        "emby_servers": [{"name": "main", "switch": True, "host": "http://emby", "api_key": "k", "proxy_port": 0}],
    }

    lock_was_free = []

    def fake_concurrency(srv):
        acquired = mgr._lock.acquire(blocking=False)
        lock_was_free.append(acquired)
        if acquired:
            mgr._lock.release()
        return {}

    mgr._account_concurrency = fake_concurrency
    mgr._account_active_remote_ips = lambda srv: {}

    status = mgr.status()
    assert status["enabled"] is True
    assert lock_was_free == [True]


def test_client_burst_evicts_stale_actors_above_threshold():
    mgr = pp.PlayProxyManager.__new__(pp.PlayProxyManager)
    mgr._client_burst_lock = threading.Lock()
    old_ts = time.monotonic() - pp._CLIENT_BURST_WINDOW_SECONDS - 60
    mgr._client_cold_items = {f"1.2.3.{i}": [(old_ts, "item-old")] for i in range(520)}
    mgr._client_burst_warned = {f"1.2.3.{i}": old_ts for i in range(520)}

    mgr._check_client_burst("9.9.9.9", "item-new", "main")
    assert "9.9.9.9" in mgr._client_cold_items
    assert len(mgr._client_cold_items) == 1
    assert len(mgr._client_burst_warned) == 0
