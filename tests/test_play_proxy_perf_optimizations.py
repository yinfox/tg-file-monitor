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


def test_playback_info_intercept_primes_item_path_and_triggers_async_prewarm():
    import json

    mgr = pp.PlayProxyManager.__new__(pp.PlayProxyManager)
    mgr._item_path_cache = pp._TTLCache()
    mgr._playback_info_prewarm_cache = pp._TTLCache()
    mgr._playback_info_prewarm_sem = threading.BoundedSemaphore(4)
    mgr._stop_event = threading.Event()
    mgr.config = {"prewarm_playback_info": True}

    called = threading.Event()
    recorded = []

    def fake_resolve(server_conf, item_id, user_agent="", meta=None, media_source_id="", client_ip=""):
        recorded.append((item_id, user_agent, dict(meta or {}), media_source_id, client_ip))
        called.set()
        return "https://cdn.example/video.mkv"

    mgr.resolve_play_url = fake_resolve

    payload = json.dumps({
        "MediaSources": [
            {"Id": "ms-115", "Path": "/CloudNAS/115open/剧集/S01E01.mkv"},
            {"Id": "ms-gy", "Path": "/CloudNAS/guangya/剧集/S01E01.mkv"},
        ]
    }).encode("utf-8")

    server_conf = {
        "name": "main",
        "switch": True,
        "host": "http://emby:8096",
        "api_key": "k",
        "filepath_mapping": "/CloudNAS/115open/ => 主号\n/CloudNAS/guangya/ => 光鸭",
    }

    def make_upstream_resp():
        resp = MagicMock(status_code=200)
        resp.headers = {"Content-Type": "application/json; charset=utf-8", "Content-Length": str(len(payload))}
        resp.content = payload
        return resp

    with patch.object(pp, "_http_request", side_effect=lambda *a, **kw: make_upstream_resp()):
        res = pp.handle_emby_request(
            mgr, server_conf, "POST",
            "/emby/Items/1001/PlaybackInfo?IsPlayback=true&MediaSourceId=ms-115",
            {"User-Agent": "Infuse/8.0"},
            client_ip="192.168.5.10",
        )
        assert res["type"] == "proxy"
        assert res["status"] == 200
        body = b"".join(res["response"].iter_content(chunk_size=16))
        assert body == payload
        # _item_path_cache 已同步预填全部 MediaSource 和默认源
        assert mgr._item_path_cache.get("item:http://emby:8096:1001:") == "/CloudNAS/115open/剧集/S01E01.mkv"
        assert mgr._item_path_cache.get("item:http://emby:8096:1001:ms-115") == "/CloudNAS/115open/剧集/S01E01.mkv"
        assert mgr._item_path_cache.get("item:http://emby:8096:1001:ms-gy") == "/CloudNAS/guangya/剧集/S01E01.mkv"
        assert called.wait(timeout=2.0)
        assert len(recorded) == 1
        assert recorded[0][0] == "1001"
        assert recorded[0][1] == "Infuse/8.0"
        assert recorded[0][2].get("_is_prewarm") is True
        assert recorded[0][3] == "ms-115"

        # 30s 内重复 PlaybackInfo 不重复触发后台预热
        res2 = pp.handle_emby_request(
            mgr, server_conf, "POST",
            "/emby/Items/1001/PlaybackInfo?IsPlayback=true&MediaSourceId=ms-115",
            {"User-Agent": "Infuse/8.0"},
            client_ip="192.168.5.10",
        )
        assert b"".join(res2["response"].iter_content()) == payload
        time.sleep(0.05)
        assert len(recorded) == 1


def test_playback_info_isplayback_false_primes_path_without_cloud_prewarm():
    import json

    mgr = pp.PlayProxyManager.__new__(pp.PlayProxyManager)
    mgr._item_path_cache = pp._TTLCache()
    mgr._playback_info_prewarm_cache = pp._TTLCache()
    mgr._playback_info_prewarm_sem = threading.BoundedSemaphore(4)
    mgr._stop_event = threading.Event()
    mgr.config = {"prewarm_playback_info": True}
    mgr.resolve_play_url = MagicMock()

    payload = json.dumps({
        "MediaSources": [{"Id": "ms-1", "Path": "/CloudNAS/115open/电影/A.mkv"}]
    }).encode("utf-8")
    server_conf = {
        "name": "main",
        "switch": True,
        "host": "http://emby:8096",
        "api_key": "k",
        "filepath_mapping": "/CloudNAS/115open/ => 主号",
    }
    resp = MagicMock(status_code=200)
    resp.headers = {"Content-Type": "application/json", "Content-Length": str(len(payload))}
    resp.content = payload

    with patch.object(pp, "_http_request", return_value=resp):
        res = pp.handle_emby_request(
            mgr, server_conf, "POST",
            "/emby/Items/1002/PlaybackInfo?IsPlayback=false&AutoOpenLiveStream=false",
            {"User-Agent": "EmbyWeb"},
        )
    assert b"".join(res["response"].iter_content()) == payload
    assert mgr._item_path_cache.get("item:http://emby:8096:1002:") == "/CloudNAS/115open/电影/A.mkv"
    time.sleep(0.05)
    mgr.resolve_play_url.assert_not_called()


def test_115_resolve_dir_cid_prefills_sibling_directories():
    acct = pp.PlayAccount115.__new__(pp.PlayAccount115)
    acct.name = "主号"
    acct._dir_cid_cache = pp._TTLCache()
    acct._dir_store = None
    acct._pace_lock = None
    acct.client = MagicMock()

    def fake_list(cid, offset=0, limit=200):
        if cid == "0":
            return {"success": True, "items": [
                {"id": "10", "name": "剧集", "is_dir": True},
                {"id": "20", "name": "电影", "is_dir": True},
            ]}
        if cid == "10":
            return {"success": True, "items": [
                {"id": "101", "name": "剧A", "is_dir": True},
                {"id": "102", "name": "剧B", "is_dir": True},
            ]}
        return {"success": True, "items": []}

    acct.client.list_folder_items.side_effect = fake_list

    assert acct.resolve_dir_cid("剧集/剧A") == "101"
    assert acct.client.list_folder_items.call_count == 2
    # 同父目录下兄弟目录 剧B 与根目录兄弟目录 电影 均已预填内存缓存，0 次额外 API 调用
    assert acct.resolve_dir_cid("剧集/剧B") == "102"
    assert acct.resolve_dir_cid("电影") == "20"
    assert acct.client.list_folder_items.call_count == 2


def test_115_find_play_copy_skips_rescan_when_snapshot_fresh():
    acct = pp.PlayAccount115.__new__(pp.PlayAccount115)
    acct.name = "小号"
    acct._play_copy_cache = pp._TTLCache()
    acct._play_copy_dir_synced = pp._TTLCache()
    acct._pace_lock = None
    acct.client = MagicMock()
    acct.client.list_folder_items.return_value = {
        "success": True,
        "items": [
            {"id": "f1", "name": "old.mkv", "size": 100, "pickcode": "pc1", "is_dir": False},
        ],
    }

    assert acct.find_play_copy("999", "ep01.mkv", 200) is None
    assert acct.client.list_folder_items.call_count == 1
    # 120s 快照有效期内，未命中其他冷集不再重复扫描整个 RediaPlay 目录
    assert acct.find_play_copy("999", "ep02.mkv", 300) is None
    assert acct.client.list_folder_items.call_count == 1
    # 之前扫描顺带预填的已有副本直接 0 API 命中
    hit = acct.find_play_copy("999", "old.mkv", 100)
    assert hit and hit["pickcode"] == "pc1"
    assert acct.client.list_folder_items.call_count == 1
    # force_refresh=True 绕过快照强制重扫
    assert acct.find_play_copy("999", "ep03.mkv", 400, force_refresh=True) is None
    assert acct.client.list_folder_items.call_count == 2


def test_guangya_locate_file_single_pass_strm_and_sibling_prefill():
    acct = pp.PlayAccountGuangya.__new__(pp.PlayAccountGuangya)
    acct.name = "光鸭"
    acct._dir_id_cache = pp._TTLCache()
    acct._file_meta_cache = pp._TTLCache()
    acct.client = MagicMock()

    def fake_fs_files(parent_id="", page=0, page_size=100):
        if parent_id == "":
            return {"code": 0, "data": {"list": [
                {"fileId": "d1", "fileName": "剧集", "resType": 2},
                {"fileId": "d2", "fileName": "电影", "resType": 2},
            ]}}
        if parent_id == "d1":
            return {"code": 0, "data": {"list": [
                {"fileId": "f1", "fileName": "S01E01.mkv", "resType": 1, "fileSize": 1024},
                {"fileId": "f2", "fileName": "S01E02.mkv", "resType": 1, "fileSize": 2048},
            ]}}
        return {"code": 0, "data": {"list": []}}

    acct.client.fs_files.side_effect = fake_fs_files

    meta1 = acct.locate_file("剧集/S01E01.strm")
    assert meta1 == {"file_id": "f1", "name": "S01E01.mkv", "size": 1024}
    # 根目录 1 次 + 剧集目录 1 次（.strm 不再扫描两次！）
    assert acct.client.fs_files.call_count == 2

    # 切下一集 S01E02.strm 命中兄弟缓存，0 次 fs_files
    meta2 = acct.locate_file("剧集/S01E02.strm")
    assert meta2 == {"file_id": "f2", "name": "S01E02.mkv", "size": 2048}
    assert acct.client.fs_files.call_count == 2


def test_123_locate_file_prefills_siblings_and_uses_pooled_http():
    acct = pp.PlayAccount123.__new__(pp.PlayAccount123)
    acct.name = "123"
    acct._mode = "web"
    acct._token = "tok"
    acct._token_expire_ts = time.time() + 3600
    acct._file_id_cache = pp._TTLCache()
    acct._file_path_cache = pp._TTLCache()
    acct._meta_cache = pp._TTLCache()

    calls = []

    def fake_http_get(url, params=None, **kwargs):
        calls.append((url, dict(params or {})))
        pid = str((params or {}).get("parentfileid"))
        resp = MagicMock()
        if pid == "0":
            resp.json.return_value = {"code": 0, "data": {"Next": -1, "InfoList": [
                {"FileId": 11, "FileName": "剧集", "Type": 1},
            ]}}
        else:
            resp.json.return_value = {"code": 0, "data": {"Next": -1, "InfoList": [
                {"FileId": 101, "FileName": "S01E01.mkv", "Type": 0, "Size": 1000, "S3KeyFlag": "k1", "Etag": "e1"},
                {"FileId": 102, "FileName": "S01E02.mkv", "Type": 0, "Size": 2000, "S3KeyFlag": "k2", "Etag": "e2"},
            ]}}
        return resp

    with patch.object(pp, "_http_get", side_effect=fake_http_get):
        m1 = acct.locate_file("剧集/S01E01.strm")
        assert m1 and m1["file_id"] == "101" and m1["name"] == "S01E01.mkv"
        assert len(calls) == 2
        # 兄弟集 S01E02.strm 与原名 S01E02.mkv 均已预填缓存，0 次额外请求
        m2 = acct.locate_file("剧集/S01E02.strm")
        assert m2 and m2["file_id"] == "102"
        assert len(calls) == 2


def test_probe_guangya_speed_uses_pooled_http_get_with_connect_timeout():
    mgr = pp.PlayProxyManager.__new__(pp.PlayProxyManager)
    mgr.config = {"guangya_speed_probe_bytes": 64 * 1024, "guangya_speed_probe_timeout": 15}
    seen_kwargs = {}

    resp = MagicMock(status_code=206)
    resp.iter_content = lambda chunk: iter([b"a" * (64 * 1024)])
    resp.__enter__ = lambda s: s
    resp.__exit__ = lambda s, *a: False

    def fake_http_get(url, **kwargs):
        seen_kwargs.update(kwargs)
        return resp

    with patch.object(pp, "_http_get", side_effect=fake_http_get):
        kbps = mgr._probe_guangya_speed("https://cdn.example/test.mkv")

    assert kbps is not None and kbps > 0
    assert seen_kwargs["timeout"] == (5, 15)


def test_playback_info_senplayer_isplayback_false_with_mediasourceid_triggers_prewarm():
    """SenPlayer 点播发 IsPlayback=false&MediaSourceId=mediasource_xxx 时必须触发异步预热。"""
    import json

    mgr = pp.PlayProxyManager.__new__(pp.PlayProxyManager)
    mgr._item_path_cache = pp._TTLCache()
    mgr._playback_info_prewarm_cache = pp._TTLCache()
    mgr._playback_info_prewarm_sem = threading.BoundedSemaphore(4)
    mgr._stop_event = threading.Event()
    mgr.config = {"prewarm_playback_info": True}

    called = threading.Event()
    recorded = []

    def fake_resolve(server_conf, item_id, user_agent="", meta=None, media_source_id="", client_ip=""):
        recorded.append((item_id, user_agent, media_source_id))
        called.set()
        return "https://cdn.example/video.mkv"

    mgr.resolve_play_url = fake_resolve

    payload = json.dumps({
        "MediaSources": [{"Id": "mediasource_1207229", "Path": "/CloudNAS/115open/电视剧/火场追凶/S01E01.mkv"}]
    }).encode("utf-8")
    server_conf = {
        "name": "emby小号",
        "switch": True,
        "host": "http://192.168.5.7:8096",
        "api_key": "k",
        "filepath_mapping": "/CloudNAS/115open => 小号@5 > 大猫丸@5 > 主号",
    }
    resp = MagicMock(status_code=200)
    resp.headers = {"Content-Type": "application/json", "Content-Length": str(len(payload))}
    resp.content = payload

    with patch.object(pp, "_http_request", return_value=resp):
        res = pp.handle_emby_request(
            mgr, server_conf, "POST",
            "/emby/Items/1207229/PlaybackInfo?UserId=u1&IsPlayback=false&AutoOpenLiveStream=false&MediaSourceId=mediasource_1207229",
            {"User-Agent": "SenPlayer/6.4.99"},
            client_ip="223.64.140.252",
        )
    assert b"".join(res["response"].iter_content()) == payload
    assert called.wait(timeout=2.0)
    assert recorded == [("1207229", "SenPlayer/6.4.99", "mediasource_1207229")]


def test_115_resolve_dir_cid_negative_caches_missing_ancestor_dir():
    """无媒体库小号查不到顶层目录后应写负缓存，后续同库换片 0 次列目录；API 异常不写负缓存。"""
    acct = pp.PlayAccount115.__new__(pp.PlayAccount115)
    acct.name = "小号"
    acct._dir_cid_cache = pp._TTLCache()
    acct._dir_store = None
    acct._pace_lock = None
    acct.client = MagicMock()
    acct.client.list_folder_items.return_value = {
        "success": True,
        "items": [{"id": "99", "name": "RediaPlay", "is_dir": True}],
    }

    assert acct.resolve_dir_cid("电影/国产电影/功夫女足") is None
    assert acct.client.list_folder_items.call_count == 1
    # 祖先目录「电影」已负缓存，后续查同顶层下其他影片 0 次 API 调用
    assert acct.resolve_dir_cid("电影/国产电影/特立独行") is None
    assert acct.resolve_dir_cid("电影/欧美电影/黑客帝国") is None
    assert acct.client.list_folder_items.call_count == 1

    # API 异常（success=False）不得写负缓存，下次可正常重试
    acct.client.list_folder_items.side_effect = [
        {"success": False, "message": "405"},
        {"success": True, "items": [{"id": "77", "name": "电视剧", "is_dir": True}]},
    ]
    assert acct.resolve_dir_cid("电视剧") is None
    assert acct.resolve_dir_cid("电视剧") == "77"


def test_client115_upload_credentials_cached_and_refreshed_on_init_failure():
    """Client115 缓存 upload_key 30 分钟；若缓存凭证触发初始化失败则自动清缓存刷新重试一次。"""
    from app.api_115 import Client115

    c = Client115.__new__(Client115)
    c.cookie = "UID=1; CID=2; SEID=3"
    c.p115_client = MagicMock()
    c._upload_cred_lock = threading.Lock()
    c._upload_cred_cache = None

    c.p115_client.upload_key.side_effect = [
        {"state": True, "data": {"userid": "u1", "userkey": "KEY_OLD"}},
        {"state": True, "data": {"userid": "u1", "userkey": "KEY_NEW"}},
    ]
    c.p115_client.upload_init.side_effect = [
        {"status": 2, "pickcode": "pc1", "fileid": 11},
        {"status": 2, "pickcode": "pc2", "fileid": 22},
        {"status": 0, "errno": 99, "statusmsg": "key expired"},
        {"status": 2, "pickcode": "pc3", "fileid": 33},
    ]

    r1 = c.check_file_exists("A" * 40, 1024, "a.mkv", target="U_1_999")
    assert r1["success"] and r1["can_transfer"] and r1["pickcode"] == "pc1"
    assert c.p115_client.upload_key.call_count == 1

    # 第二次直接命中 upload_key 缓存，不再调 upload_key
    r2 = c.check_file_exists("B" * 40, 2048, "b.mkv", target="U_1_999")
    assert r2["success"] and r2["can_transfer"] and r2["pickcode"] == "pc2"
    assert c.p115_client.upload_key.call_count == 1

    # 第三次模拟旧 key 失效 -> 自动清缓存重拉 upload_key 并重试 upload_init 成功
    r3 = c.check_file_exists("C" * 40, 4096, "c.mkv", target="U_1_999")
    assert r3["success"] and r3["can_transfer"] and r3["pickcode"] == "pc3"
    assert c.p115_client.upload_key.call_count == 2


def test_guangya_play_proxy_cursor_pagination_and_duplicate_guard():
    from unittest.mock import MagicMock
    from app import play_proxy as pp

    acct = pp.PlayAccountGuangya.__new__(pp.PlayAccountGuangya)
    acct.name = "gy-test"
    acct._dir_id_cache = pp._TTLCache()
    acct._file_meta_cache = pp._TTLCache()
    acct.client = MagicMock()
    page1 = [{"fileId": f"f{i}", "fileName": f"E{i:03d}.mkv", "resType": 1, "fileSize": 100} for i in range(100)]
    page2 = [{"fileId": f"f{i}", "fileName": f"E{i:03d}.mkv", "resType": 1, "fileSize": 100} for i in range(100, 120)]
    acct.client.fs_files.side_effect = [
        {"code": 0, "data": {"list": page1, "total": 120, "cursor": 100, "hasMore": True}},
        {"code": 0, "data": {"list": page2, "total": 120, "cursor": 200, "hasMore": None}},
    ]
    items = acct._list_children("root")
    assert len(items) == 120
    assert acct.client.fs_files.call_args_list[1].kwargs["cursor"] == 100

    acct.client.fs_files.side_effect = None
    acct.client.fs_files.return_value = {"code": 0, "data": {"list": page1}}
    dup_items = acct._list_children("root")
    assert len(dup_items) == 100
    assert acct.client.fs_files.call_count == 4
