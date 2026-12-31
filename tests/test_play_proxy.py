# -*- coding: utf-8 -*-
"""播放代理（Redia 移植）单元测试。"""

import json
import time
from unittest import mock

import pytest

from app import play_proxy
from app.play_proxy import (
    PlayProxyManager,
    PlayCopyRegistry,
    _TTLCache,
    parse_filepath_mapping,
)


class TestParseFilepathMapping:
    def test_trailing_slash_on_account_name(self):
        rules = parse_filepath_mapping("/CloudNAS/115open/ => 主号/")
        assert rules == [("/CloudNAS/115open/", ["主号"], [], [], None, False)]

    def test_direct_account(self):
        rules = parse_filepath_mapping("/CloudNAS/115open/ => 主号\n")
        assert rules == [("/CloudNAS/115open/", ["主号"], [], [], None, False)]

    def test_random_select_multi_account(self):
        rules = parse_filepath_mapping("/CloudNAS/115open/ => 主号,备号")
        assert rules == [("/CloudNAS/115open/", ["主号", "备号"], [], [], None, False)]

    def test_random_select_chinese_comma(self):
        rules = parse_filepath_mapping("/CloudNAS/115open/ => 主号，备号，三号")
        assert rules == [("/CloudNAS/115open/", ["主号", "备号", "三号"], [], [], None, False)]

    def test_priority_chain(self):
        rules = parse_filepath_mapping("/CloudNAS/115open/ => 小号@5 > 大号@5 > 主号")
        assert rules == [("/CloudNAS/115open/", ["小号", "大号", "主号"], [], [5, 5, None], None, False)]

    def test_priority_chain_no_threshold_tail(self):
        rules = parse_filepath_mapping("/CloudNAS/115open => 小号@3 > 主号")
        assert rules == [("/CloudNAS/115open/", ["小号", "主号"], [], [3, None], None, False)]

    def test_cross_account(self):
        rules = parse_filepath_mapping("/CloudNAS/115open => 主号 >> 小号")
        assert rules == [("/CloudNAS/115open/", ["主号"], ["小号"], [], None, False)]

    def test_cross_account_multi_target(self):
        rules = parse_filepath_mapping("/CloudNAS/115open => 主号 >> 小号1,小号2")
        assert rules == [("/CloudNAS/115open/", ["主号"], ["小号1", "小号2"], [], None, False)]

    def test_http_target(self):
        rules = parse_filepath_mapping("/CloudNAS/光鸭云盘/ => http://192.168.1.10:5244/d/光鸭云盘/")
        assert rules == [("/CloudNAS/光鸭云盘/", None, None, [], "http://192.168.1.10:5244/d/光鸭云盘/", False)]

    def test_longest_prefix_first(self):
        rules = parse_filepath_mapping(
            "/CloudNAS/ => 主号\n/CloudNAS/115open/ => 小号"
        )
        assert rules[0][0] == "/CloudNAS/115open/"

    def test_skip_comments_and_garbage(self):
        rules = parse_filepath_mapping("# 注释\n\n没有箭头\n/a/ => b\n")
        assert rules == [("/a/", ["b"], [], [], None, False)]


class TestTTLCache:
    def test_set_get(self):
        c = _TTLCache()
        c.set("k", "v", 60)
        assert c.get("k") == "v"

    def test_expire(self):
        c = _TTLCache()
        c.set("k", "v", 1)
        with mock.patch("time.monotonic", return_value=time.monotonic() + 10):
            assert c.get("k") is None


class _FakeAccount:
    """模拟 PlayAccount115。"""

    def __init__(self, name, meta=None, url="http://dl.115.com/x"):
        self.name = name
        self.available = True
        self._meta = meta
        self._url = url
        self.transfer_calls = []
        self.play_cid = "999"
        self.auto_delete = False

    def locate_file(self, rel_path, ttl=300):
        return self._meta

    def ensure_play_copy_cid(self):
        return self.play_cid

    def second_transfer_from(self, source, meta, play_cid):
        self.transfer_calls.append((source.name, meta["name"], play_cid))
        return {"pickcode": "pc-copy-1", "file_id": "fid-copy-1", "name": meta["name"], "reused": False}

    def get_download_url(self, pickcode, user_agent=""):
        return f"{self._url}?pc={pickcode}"

    def status(self):
        return {"name": self.name, "available": True}


_META = {"id": "1", "name": "Movie.mkv", "sha1": "ABC", "size": 12345, "pickcode": "pc-src-1"}


def _make_manager(**cfg_over):
    mgr = PlayProxyManager.__new__(PlayProxyManager)
    import threading
    mgr._lock = threading.Lock()
    mgr._servers = {}
    mgr._accounts = {}
    mgr._url_cache = _TTLCache()
    mgr._item_path_cache = _TTLCache()
    mgr._active_plays = {}
    mgr._active_plays_lock = threading.Lock()
    mgr._sessions_cache = {}
    cfg = {
        "enabled": True,
        "url_cache_expire": 1800,
        "accounts_115": [],
        "emby_servers": [],
    }
    cfg.update(cfg_over)
    mgr.config = cfg
    mgr.registry = PlayCopyRegistry(path="/tmp/test_play_copies_unit.json")
    mgr._stop_event = threading.Event()
    mgr._scheduler_thread = None
    mgr._last_clean_mark = {}
    return mgr


class TestResolve115Url:
    def test_direct_play_same_account(self):
        mgr = _make_manager()
        acc = _FakeAccount("主号", meta=_META)
        mgr._accounts = {"主号": acc}
        url = mgr._resolve_115_url("主号", None, "movies/Movie.mkv")
        assert url == "http://dl.115.com/x?pc=pc-src-1"
        assert acc.transfer_calls == []

    def test_cross_account_second_transfer(self):
        mgr = _make_manager()
        src = _FakeAccount("主号", meta=_META)
        dst = _FakeAccount("小号", url="http://dl.115.com/small")
        mgr._accounts = {"主号": src, "小号": dst}
        url = mgr._resolve_115_url("主号", "小号", "movies/Movie.mkv")
        # 秒传到小号，用小号 pickcode 出链
        assert dst.transfer_calls == [("主号", "Movie.mkv", "999")]
        assert url == "http://dl.115.com/small?pc=pc-copy-1"

    def test_url_cached(self):
        mgr = _make_manager()
        acc = _FakeAccount("主号", meta=_META)
        calls = []
        acc.get_download_url = lambda pc, user_agent="": calls.append(pc) or f"http://u/{pc}"
        mgr._accounts = {"主号": acc}
        mgr._resolve_115_url("主号", None, "movies/Movie.mkv")
        mgr._resolve_115_url("主号", None, "movies/Movie.mkv")
        assert calls == ["pc-src-1"]  # 第二次命中缓存

    def test_transfer_fail_fallback_to_source(self):
        mgr = _make_manager()
        src = _FakeAccount("主号", meta=_META)
        dst = _FakeAccount("小号")
        dst.second_transfer_from = lambda *a, **k: None
        mgr._accounts = {"主号": src, "小号": dst}
        url = mgr._resolve_115_url("主号", "小号", "movies/Movie.mkv")
        assert url == "http://dl.115.com/x?pc=pc-src-1"  # 回退主号直链

    def test_transfer_timeout_fallback_to_source(self):
        mgr = _make_manager()
        src = _FakeAccount("主号", meta=_META)
        dst = _FakeAccount("小号", url="http://dl.115.com/small")

        def _block(*a, **k):
            time.sleep(5)
            return {"pickcode": "pc-copy-1", "file_id": "fid-copy-1", "name": _META["name"], "reused": False}

        dst.second_transfer_from = _block
        mgr._accounts = {"主号": src, "小号": dst}
        with mock.patch.object(play_proxy, "_SECOND_TRANSFER_TIMEOUT_SECONDS", 0.2):
            url = mgr._resolve_115_url("主号", "小号", "movies/Movie.mkv")
        # 秒传超时（阻塞 5s > 0.2s 预算）→ 回退主号直链
        assert url == "http://dl.115.com/x?pc=pc-src-1"

    def test_transfer_within_timeout_uses_copy(self):
        mgr = _make_manager()
        src = _FakeAccount("主号", meta=_META)
        dst = _FakeAccount("小号", url="http://dl.115.com/small")
        mgr._accounts = {"主号": src, "小号": dst}
        with mock.patch.object(play_proxy, "_SECOND_TRANSFER_TIMEOUT_SECONDS", 5):
            url = mgr._resolve_115_url("主号", "小号", "movies/Movie.mkv")
        # 秒传在预算内返回 → 用小号副本出链
        assert url == "http://dl.115.com/small?pc=pc-copy-1"

    def test_transfer_fail_cooldown_skips_retry(self):
        mgr = _make_manager()
        mgr._transfer_fail_cache = _TTLCache()  # 启用负缓存（__new__ 构造默认缺失）
        src = _FakeAccount("主号", meta=_META)
        dst = _FakeAccount("小号")
        dst.second_transfer_from = lambda *a, **k: None
        mgr._accounts = {"主号": src, "小号": dst}
        # 第一次：秒传失败，回退主号直链，并记入负缓存
        assert mgr._resolve_115_url("主号", "小号", "movies/Movie.mkv") == "http://dl.115.com/x?pc=pc-src-1"
        # 第二次（冷却期内）：跳过秒传，直接回退主号，不再调用 second_transfer_from
        calls = []
        dst.second_transfer_from = lambda *a, **k: calls.append(1) or None
        assert mgr._resolve_115_url("主号", "小号", "movies/Movie.mkv") == "http://dl.115.com/x?pc=pc-src-1"
        assert calls == []

    def test_transfer_fail_cooldown_expires_then_retry(self):
        mgr = _make_manager()
        mgr._transfer_fail_cache = _TTLCache()
        src = _FakeAccount("主号", meta=_META)
        dst = _FakeAccount("小号", url="http://dl.115.com/small")
        dst.second_transfer_from = lambda *a, **k: None
        mgr._accounts = {"主号": src, "小号": dst}
        mgr._resolve_115_url("主号", "小号", "movies/Movie.mkv")  # 失败，入负缓存
        # 推进 31s 使负缓存过期，秒传恢复成功
        with mock.patch("time.monotonic", return_value=time.monotonic() + 31):
            dst.second_transfer_from = lambda source, meta, play_cid: {
                "pickcode": "pc-copy-1", "file_id": "fid-copy-1", "name": meta["name"], "reused": False}
            url = mgr._resolve_115_url("主号", "小号", "movies/Movie.mkv")
        assert url == "http://dl.115.com/small?pc=pc-copy-1"

    def test_multi_target_second_transfer_first_success(self):
        mgr = _make_manager()
        src = _FakeAccount("主号", meta=_META)
        dst1 = _FakeAccount("小号1", url="http://dl.115.com/s1")
        dst2 = _FakeAccount("小号2", url="http://dl.115.com/s2")
        mgr._accounts = {"主号": src, "小号1": dst1, "小号2": dst2}
        with mock.patch.object(play_proxy.random, "shuffle", side_effect=lambda x: None):
            url = mgr._resolve_115_url(["主号"], ["小号1", "小号2"], "movies/Movie.mkv")
        # 顺序不 shuffle：先秒传小号1，成功即用，不再试小号2
        assert dst1.transfer_calls == [("主号", "Movie.mkv", "999")]
        assert dst2.transfer_calls == []
        assert url == "http://dl.115.com/s1?pc=pc-copy-1"

    def test_multi_target_second_transfer_retry_next(self):
        mgr = _make_manager()
        src = _FakeAccount("主号", meta=_META)
        dst1 = _FakeAccount("小号1", url="http://dl.115.com/s1")
        dst1.second_transfer_from = lambda *a, **k: None
        dst2 = _FakeAccount("小号2", url="http://dl.115.com/s2")
        mgr._accounts = {"主号": src, "小号1": dst1, "小号2": dst2}
        with mock.patch.object(play_proxy.random, "shuffle", side_effect=lambda x: None):
            url = mgr._resolve_115_url(["主号"], ["小号1", "小号2"], "movies/Movie.mkv")
        # 小号1 秒传失败，继续小号2 成功
        assert dst2.transfer_calls == [("主号", "Movie.mkv", "999")]
        assert url == "http://dl.115.com/s2?pc=pc-copy-1"

    def test_random_select_multiple_sources(self):
        mgr = _make_manager()
        src1 = _FakeAccount("主号", meta=_META, url="http://dl.115.com/main")
        src2 = _FakeAccount("备号", meta=dict(_META, pickcode="pc-src-2"), url="http://dl.115.com/alt")
        mgr._accounts = {"主号": src1, "备号": src2}
        with mock.patch.object(play_proxy.random, "shuffle", side_effect=lambda x: None):
            url = mgr._resolve_115_url(["主号", "备号"], [], "movies/Movie.mkv")
        # 冻结顺序 [主号, 备号]：主号有文件，直接出链不秒传
        assert url == "http://dl.115.com/main?pc=pc-src-1"
        assert src1.transfer_calls == [] and src2.transfer_calls == []

    def test_random_select_second_transfer_fallback(self):
        mgr = _make_manager()
        src = _FakeAccount("主号", meta=_META, url="http://dl.115.com/main")
        dst = _FakeAccount("小号", meta=None, url="http://dl.115.com/small")
        mgr._accounts = {"主号": src, "小号": dst}
        with mock.patch.object(play_proxy.random, "shuffle", side_effect=lambda x: None):
            url = mgr._resolve_115_url(["小号", "主号"], [], "movies/Movie.mkv")
        # 冻结顺序 [小号, 主号]：小号缺文件，秒传兜底 主号->小号，小号出链
        assert dst.transfer_calls == [("主号", "Movie.mkv", "999")]
        assert url == "http://dl.115.com/small?pc=pc-copy-1"

    def test_random_select_all_missing_returns_none(self):
        mgr = _make_manager()
        src1 = _FakeAccount("主号", meta=None)
        src2 = _FakeAccount("备号", meta=None)
        mgr._accounts = {"主号": src1, "备号": src2}
        with mock.patch.object(play_proxy.random, "shuffle", side_effect=lambda x: None):
            assert mgr._resolve_115_url(["主号", "备号"], [], "movies/Movie.mkv") is None

    def test_missing_file_returns_none(self):
        mgr = _make_manager()
        acc = _FakeAccount("主号", meta=None)
        mgr._accounts = {"主号": acc}
        assert mgr._resolve_115_url("主号", None, "movies/None.mkv") is None


class TestPriorityChain:
    def _mgr(self):
        mgr = _make_manager()
        small = _FakeAccount("小号", meta=_META, url="http://dl.115.com/small")
        big = _FakeAccount("大号", meta=dict(_META, pickcode="pc-big"), url="http://dl.115.com/big")
        main = _FakeAccount("主号", meta=dict(_META, pickcode="pc-main"), url="http://dl.115.com/main")
        mgr._accounts = {"小号": small, "大号": big, "主号": main}
        return mgr

    def test_below_threshold_uses_first(self):
        mgr = self._mgr()
        url = mgr._resolve_115_url(["小号", "大号", "主号"], [], "movies/Movie.mkv",
                                   thresholds=[5, 5, None], server_conf={})
        assert url == "http://dl.115.com/small?pc=pc-src-1"

    def test_over_threshold_skips_to_next(self):
        mgr = self._mgr()
        # 给小号登记 5 个活跃播放（并发满），应切大号
        for i in range(5):
            mgr.register_active_play(f"dev{i}", f"item{i}", "小号", "e1")
        url = mgr._resolve_115_url(["小号", "大号", "主号"], [], "movies/Movie.mkv",
                                   thresholds=[5, 5, None], server_conf={})
        assert url == "http://dl.115.com/big?pc=pc-big"

    def test_concurrency_counts_only_115_accounts(self):
        mgr = self._mgr()
        mgr.register_active_play("d1", "i1", "小号", "e1")
        mgr.register_active_play("d2", "i2", "小号", "e1")
        mgr.register_active_play("d3", "i3", "HTTP映射", "e1")  # 非 115 账号不登记
        with mock.patch.object(mgr, "_get_emby_sessions", return_value=None):
            counts = mgr._account_concurrency({"host": "", "api_key": ""})
        assert counts.get("小号") == 2
        assert "HTTP映射" not in counts

    def test_stopped_session_is_pruned(self):
        mgr = self._mgr()
        mgr.register_active_play("d1", "i1", "小号", "e1")
        mgr.register_active_play("d2", "i2", "小号", "e1")
        # Emby 会话里只有 d1/i1 还活跃，d2/i2 已停播 → 小号并发应只算 1
        sessions = [
            {"DeviceId": "d1", "NowPlayingItem": {"Id": "i1"}},
            {"DeviceId": "d2", "NowPlayingItem": None},
        ]
        with mock.patch.object(mgr, "_get_emby_sessions", return_value=sessions):
            counts = mgr._account_concurrency({"host": "h", "api_key": "k"})
        assert counts.get("小号") == 1

    def test_item_fallback_when_device_mismatch(self):
        mgr = self._mgr()
        mgr.register_active_play("devA", "i1", "小号", "e1")
        # 代理提取的 device 与 Emby 会话 DeviceId 不一致，但同一 item 仍在播 → 兜底保留
        sessions = [{"DeviceId": "DEV-B", "NowPlayingItem": {"Id": "i1"}}]
        with mock.patch.object(mgr, "_get_emby_sessions", return_value=sessions):
            counts = mgr._account_concurrency({"host": "h", "api_key": "k"})
        assert counts.get("小号") == 1

    def test_device_case_insensitive(self):
        mgr = self._mgr()
        mgr.register_active_play("f7a79fe1-e6ce", "i1", "小号", "e1")
        sessions = [{"DeviceId": "F7A79FE1-E6CE", "NowPlayingItem": {"Id": "i1"}}]
        with mock.patch.object(mgr, "_get_emby_sessions", return_value=sessions):
            counts = mgr._account_concurrency({"host": "h", "api_key": "k"})
        assert counts.get("小号") == 1

    def test_active_plays_persist(self, tmp_path):
        import json as _json
        mgr = self._mgr()
        mgr._active_plays_file = str(tmp_path / "active.json")
        mgr.register_active_play("d1", "i1", "小号", "e1")
        data = _json.load(open(mgr._active_plays_file, encoding="utf-8"))
        assert "d1|i1" in data and data["d1|i1"]["account"] == "小号"
        # 新实例加载恢复
        mgr2 = self._mgr()
        mgr2._active_plays_file = str(tmp_path / "active.json")
        mgr2._load_active_plays()
        assert ("d1", "i1") in mgr2._active_plays

    def test_register_without_device_still_counts_via_item(self):
        mgr = self._mgr()
        mgr.register_active_play("", "i1", "小号", "e1")  # device 提取不到也登记
        sessions = [{"DeviceId": "whatever", "NowPlayingItem": {"Id": "i1"}}]
        with mock.patch.object(mgr, "_get_emby_sessions", return_value=sessions):
            counts = mgr._account_concurrency({"host": "h", "api_key": "k"})
        assert counts.get("小号") == 1

    def test_missing_file_second_transfer_fallback(self):
        mgr = self._mgr()
        # 小号缺文件，优先级链选中它时应从有文件的 holder 秒传兜底
        small = _FakeAccount("小号", meta=None, url="http://dl.115.com/small")
        big = _FakeAccount("大号", meta=dict(_META, pickcode="pc-big"), url="http://dl.115.com/big")
        main = _FakeAccount("主号", meta=dict(_META, pickcode="pc-main"), url="http://dl.115.com/main")
        mgr._accounts = {"小号": small, "大号": big, "主号": main}
        url = mgr._resolve_115_url(["小号", "大号", "主号"], [], "movies/Movie.mkv",
                                   thresholds=[5, 5, None], server_conf={})
        # 小号缺文件 → 从大号（holder）秒传副本，小号出链
        assert small.transfer_calls == [("大号", "Movie.mkv", "999")]
        assert url == "http://dl.115.com/small?pc=pc-copy-1"


class TestResolvePlayUrl:
    def _mgr_with_emby(self, mapping):
        mgr = _make_manager()
        mgr._accounts = {"主号": _FakeAccount("主号", meta=_META)}
        mgr._item_path_cache.set("item:http://emby:8096:it1:", "/CloudNAS/115open/movies/Movie.mkv", 600)
        return mgr, {
            "name": "e1", "host": "http://emby:8096", "api_key": "k",
            "proxy_port": 9000, "filepath_mapping": mapping, "switch": True,
        }

    def test_prefix_match(self):
        mgr, srv = self._mgr_with_emby("/CloudNAS/115open/ => 主号")
        url = mgr.resolve_play_url(srv, "it1")
        assert url == "http://dl.115.com/x?pc=pc-src-1"

    def test_http_mapping(self):
        mgr, srv = self._mgr_with_emby("/CloudNAS/115open/ => http://192.168.1.10:5244/d/115open/")
        url = mgr.resolve_play_url(srv, "it1")
        assert url == "http://192.168.1.10:5244/d/115open/movies/Movie.mkv"

    def test_no_rule_match(self):
        mgr, srv = self._mgr_with_emby("/other/ => 主号")
        assert mgr.resolve_play_url(srv, "it1") is None


class TestPlayCopyRegistry:
    def test_add_and_take(self, tmp_path):
        reg = PlayCopyRegistry(path=str(tmp_path / "copies.json"))
        reg.add("小号", "fid1", "a.mkv")
        reg.add("小号", "fid1", "a.mkv")  # 去重
        reg.add("小号", "fid2", "b.mkv")
        assert len(reg.all()) == 2
        taken = reg.take_account_records("小号")
        assert len(taken) == 2
        assert reg.all() == []

    def test_persist(self, tmp_path):
        p = str(tmp_path / "copies.json")
        PlayCopyRegistry(path=p).add("小号", "fid1", "a.mkv")
        reg2 = PlayCopyRegistry(path=p)
        assert reg2.all()[0]["file_id"] == "fid1"


class TestEmbyClientStrm:
    def _mock_emby(self, payload):
        resp = mock.Mock()
        resp.json.return_value = {"Items": [payload]}
        resp.raise_for_status = lambda: None
        return mock.patch("app.play_proxy.requests.get", return_value=resp)

    def test_strm_prefers_mediasource_path(self):
        from app.play_proxy import EmbyClient
        payload = {
            "Path": "/media/电影/x.strm",
            "MediaSources": [{"Path": "/CloudNAS/115open/电影/x.mkv"}],
        }
        with self._mock_emby(payload):
            path = EmbyClient("http://emby:8096", "k").item_path("abc123")
        assert path == "/CloudNAS/115open/电影/x.mkv"

    def test_non_strm_uses_path(self):
        from app.play_proxy import EmbyClient
        payload = {
            "Path": "/media/电影/x.mkv",
            "MediaSources": [{"Path": "/media/电影/x.mkv"}],
        }
        with self._mock_emby(payload):
            path = EmbyClient("http://emby:8096", "k").item_path("abc123")
        assert path == "/media/电影/x.mkv"

    def test_media_source_id_selects_version(self):
        """多版本：按 MediaSourceId 选对应源，不再永远命中第一个。"""
        from app.play_proxy import EmbyClient
        payload = {
            "Path": "/CloudNAS/光鸭云盘/电影/x.mkv",
            "MediaSources": [
                {"Id": "ms_guangya", "Path": "/CloudNAS/光鸭云盘/电影/x.mkv"},
                {"Id": "ms_115", "Path": "/CloudNAS/115open/电影/x.mkv"},
            ],
        }
        with self._mock_emby(payload):
            client = EmbyClient("http://emby:8096", "k")
            assert client.item_path("abc123", "ms_115") == "/CloudNAS/115open/电影/x.mkv"
            assert client.item_path("abc123", "ms_guangya") == "/CloudNAS/光鸭云盘/电影/x.mkv"

    def test_media_source_id_no_match_fallback(self):
        """MediaSourceId 匹配不到时回退默认源，不返回 None。"""
        from app.play_proxy import EmbyClient
        payload = {
            "Path": "/CloudNAS/光鸭云盘/电影/x.mkv",
            "MediaSources": [{"Id": "ms_guangya", "Path": "/CloudNAS/光鸭云盘/电影/x.mkv"}],
        }
        with self._mock_emby(payload):
            path = EmbyClient("http://emby:8096", "k").item_path("abc123", "ms_unknown")
        assert path == "/CloudNAS/光鸭云盘/电影/x.mkv"

    def test_media_source_id_case_insensitive(self):
        """MediaSourceId 匹配大小写不敏感（Emby 的 Id 是 hex，客户端可能改大小写）。"""
        from app.play_proxy import EmbyClient
        payload = {
            "Path": "/a/x.mkv",
            "MediaSources": [
                {"Id": "AA11", "Path": "/a/x.mkv"},
                {"Id": "BB22", "Path": "/b/x.mkv"},
            ],
        }
        with self._mock_emby(payload):
            path = EmbyClient("http://emby:8096", "k").item_path("abc123", "bb22")
        assert path == "/b/x.mkv"

    def test_grouped_version_msid_points_to_other_item(self):
        """分组版本：msid 形如 mediasource_<版本itemId>，本 item 匹配不到时落到该版本 item。"""
        from app.play_proxy import EmbyClient

        def fake_get(url, params=None, timeout=None):
            iid = (params or {}).get("Ids")
            payloads = {
                "675489": {  # 主版本（光鸭）
                    "Path": "/media/光鸭/电影/x/x.strm",
                    "MediaSources": [{"Id": "mediasource_675489",
                                      "Path": "/CloudNAS/光鸭云盘/电影/x.mkv"}],
                },
                "71005": {  # 115 版本
                    "Path": "/media/电影/x/x.strm",
                    "MediaSources": [{"Id": "mediasource_71005",
                                      "Path": "/CloudNAS/115open/电影/x.mp4"}],
                },
            }
            resp = mock.Mock()
            resp.json.return_value = {"Items": [payloads[iid]]}
            resp.raise_for_status = lambda: None
            return resp

        with mock.patch("app.play_proxy.requests.get", side_effect=fake_get):
            client = EmbyClient("http://emby:8096", "k")
            # 选 115 版本：msid 指向 71005
            assert client.item_path("675489", "mediasource_71005") == "/CloudNAS/115open/电影/x.mp4"
            # 选光鸭版本：本 item 直接命中
            assert client.item_path("675489", "mediasource_675489") == "/CloudNAS/光鸭云盘/电影/x.mkv"


class TestUrlTypeStrm:
    def test_url_strm_passthrough(self):
        mgr = _make_manager()
        mgr._item_path_cache.set("item:http://emby:8096:abc123:", "http://192.168.1.10:5244/d/光鸭云盘/x.mkv", 600)
        srv = {"name": "e1", "host": "http://emby:8096", "api_key": "k", "filepath_mapping": "", "switch": True}
        assert mgr.resolve_play_url(srv, "abc123") == "http://192.168.1.10:5244/d/光鸭云盘/x.mkv"


class TestHandleEmbyRequest:
    def _mgr(self):
        mgr = _make_manager()
        mgr._accounts = {"主号": _FakeAccount("主号", meta=_META)}
        mgr._item_path_cache.set("item:http://emby:8096:abc123:", "/CloudNAS/115open/movies/Movie.mkv", 600)
        return mgr

    _SRV = {"name": "e1", "host": "http://emby:8096", "api_key": "k",
            "filepath_mapping": "/CloudNAS/115open/ => 主号", "switch": True}

    def test_redirect_on_stream_path(self):
        result = play_proxy.handle_emby_request(
            self._mgr(), self._SRV, "GET", "/emby/videos/abc123/stream.mkv?static=true", {})
        assert result["type"] == "redirect"
        assert result["url"].startswith("http://dl.115.com/x")

    def test_token_reject(self):
        srv = dict(self._SRV, token="abc")
        result = play_proxy.handle_emby_request(
            self._mgr(), srv, "GET", "/emby/videos/abc123/stream.mkv", {})
        assert result == {"type": "error", "status": 403, "message": "invalid token"}

    def test_token_accept_via_query(self):
        srv = dict(self._SRV, token="abc")
        result = play_proxy.handle_emby_request(
            self._mgr(), srv, "GET", "/emby/videos/abc123/stream.mkv?token=abc", {})
        assert result["type"] == "redirect"

    def test_media_source_id_passed_through(self):
        """回归：无 token 时 MediaSourceId 必须解析生效。

        曾有函数内局部 import parse_qs 使其成为函数级局部变量，无 token 时
        解析处抛 UnboundLocalError 被静默吞掉，msid 永远为空。"""
        mgr = _make_manager()
        mgr._accounts = {"主号": _FakeAccount("主号", meta=_META)}
        mgr._item_path_cache.set(
            "item:http://emby:8096:abc123:", "/CloudNAS/115open/movies/Movie.mkv", 600)
        mgr._item_path_cache.set(
            "item:http://emby:8096:abc123:ms_gy", "http://192.168.1.10:5244/d/gy/x.mkv", 600)
        # 带 MediaSourceId=ms_gy → URL 型路径直接 302 到光鸭地址
        result = play_proxy.handle_emby_request(
            mgr, self._SRV, "GET",
            "/emby/videos/abc123/stream.mkv?static=true&MediaSourceId=ms_gy", {})
        assert result["type"] == "redirect"
        assert result["url"] == "http://192.168.1.10:5244/d/gy/x.mkv"
        # 不带 → 走默认源（115 映射）
        result2 = play_proxy.handle_emby_request(
            mgr, self._SRV, "GET", "/emby/videos/abc123/stream.mkv?static=true", {})
        assert result2["type"] == "redirect"
        assert result2["url"].startswith("http://dl.115.com/x")


class TestCleanCopies:
    def test_clean_deletes_registered(self, tmp_path):
        mgr = _make_manager()
        mgr.registry = PlayCopyRegistry(path=str(tmp_path / "copies.json"))
        acc = _FakeAccount("小号")
        deleted = []

        class FakeClient:
            def delete_items(self, ids):
                deleted.extend(ids)
                return {"success": True}

        acc.client = FakeClient()
        mgr.registry.add("小号", "fid1", "a.mkv")
        result = mgr.clean_play_copies(acc)
        assert result["deleted"] == 1
        assert deleted == ["fid1"]
        assert mgr.registry.all() == []


class TestRewriteLocation:
    def test_absolute_upstream_url(self):
        from app.play_proxy import _rewrite_location
        out = _rewrite_location(
            "http://192.168.0.3:8096/web/index.html",
            "http://192.168.0.3:8096",
            "https://hdapi.example.com/playproxy/emby",
        )
        assert out == "https://hdapi.example.com/playproxy/emby/web/index.html"

    def test_relative_path_keeps_prefix(self):
        from app.play_proxy import _rewrite_location
        out = _rewrite_location("/web/index.html", "http://x", "https://h/playproxy/emby")
        assert out == "https://h/playproxy/emby/web/index.html"

    def test_port_mode_no_prefix(self):
        from app.play_proxy import _rewrite_location
        out = _rewrite_location("/web/index.html", "http://x", "http://1.2.3.4:9000")
        assert out == "http://1.2.3.4:9000/web/index.html"

    def test_unrelated_url_untouched(self):
        from app.play_proxy import _rewrite_location
        out = _rewrite_location("https://other.com/a", "http://x", "https://h/playproxy/emby")
        assert out == "https://other.com/a"


class TestPlayAccount123:
    def _make_account(self):
        from app.play_proxy import PlayAccount123
        acc = PlayAccount123("123", {"client_id": "c1", "client_secret": "s1"})
        acc._token = "tok"
        acc._token_expire_ts = time.time() + 86400
        return acc

    def test_locate_and_download(self):
        acc = self._make_account()
        responses = {
            "/api/v2/file/list": {"fileList": [
                {"fileId": 11, "filename": "电影", "type": 1},
                {"fileId": 22, "filename": "Movie.mkv", "type": 0, "size": 100},
            ], "lastFileId": -1},
            "/api/v1/file/download_info": {"downloadUrl": "https://123cdn/x?sign=1"},
        }
        def fake_api(path, params, _retried=False):
            if path == "/api/v2/file/list" and params.get("parentFileId") not in ("0", 0):
                return {"fileList": [{"fileId": 22, "filename": "Movie.mkv", "type": 0, "size": 100}], "lastFileId": -1}
            return responses[path]
        acc._api_get = fake_api
        meta = acc.locate_file("电影/Movie.mkv")
        assert meta and meta["file_id"] == "22"
        assert acc.get_download_url("22") == "https://123cdn/x?sign=1"

    def test_dispatcher_routes_123(self):
        from app.play_proxy import PlayProxyManager
        acc = self._make_account()
        acc.locate_file = lambda p: {"file_id": "22", "name": "Movie.mkv", "size": 100}
        acc.get_download_url = lambda fid, user_agent="": f"http://cdn/{fid}"
        m = PlayProxyManager.__new__(PlayProxyManager)
        m._accounts = {"123": acc}
        m._url_cache = play_proxy._TTLCache()
        m.config = {"url_cache_expire": 1800}
        url = m._resolve_account_url("123", None, "电影/Movie.mkv")
        assert url == "http://cdn/22"
        # 缓存命中（不再调用出链）
        acc.get_download_url = lambda fid, user_agent="": None
        assert m._resolve_account_url("123", None, "电影/Movie.mkv") == "http://cdn/22"


class TestLocalStreamFallback:
    def test_range_parse_middle(self, tmp_path):
        p = tmp_path / "Movie.mkv"
        p.write_bytes(b"x" * 1000)
        r = play_proxy._stream_file_result(str(p), "bytes=100-199")
        assert r["type"] == "stream_file" and r["status"] == 206
        assert r["start"] == 100 and r["end"] == 199
        assert dict(r["headers"])["Content-Range"] == "bytes 100-199/1000"

    def test_range_suffix(self, tmp_path):
        p = tmp_path / "Movie.mkv"
        p.write_bytes(b"x" * 1000)
        r = play_proxy._stream_file_result(str(p), "bytes=-200")
        assert r["status"] == 206 and r["start"] == 800 and r["end"] == 999

    def test_no_range(self, tmp_path):
        p = tmp_path / "Movie.mkv"
        p.write_bytes(b"x" * 1000)
        r = play_proxy._stream_file_result(str(p))
        assert r["status"] == 200 and r["end"] == 999
        assert dict(r["headers"])["Content-Type"] == "video/x-matroska"

    def test_relay_mapping(self):
        rules = parse_filepath_mapping("/CloudNAS/光鸭云盘/ => proxy http://192.168.1.10:5244/d/光鸭云盘/")
        assert rules == [("/CloudNAS/光鸭云盘/", None, None, [], "http://192.168.1.10:5244/d/光鸭云盘/", True)]


class TestHttpRedirectResolve:
    """HTTP 映射服务端代拉 302（Redia 同款，2026-10-28）。"""

    def test_follows_redirect_to_final_url(self):
        mgr = _make_manager()
        resp = mock.Mock()
        resp.url = "https://txgz01-httpdown.guangyacdn.com/download/?fid=abc"
        with mock.patch.object(play_proxy.requests, "head", return_value=resp) as mh:
            url = mgr._resolve_http_redirect("http://192.168.1.10:5244/d/光鸭云盘/a.mkv")
        assert url == resp.url
        assert mh.call_args.kwargs.get("allow_redirects") is True
        # 二次调用走缓存，不再发 HEAD
        with mock.patch.object(play_proxy.requests, "head", return_value=resp) as mh2:
            url2 = mgr._resolve_http_redirect("http://192.168.1.10:5244/d/光鸭云盘/a.mkv")
        assert url2 == resp.url
        assert mh2.call_count == 0

    def test_no_redirect_returns_original(self):
        mgr = _make_manager()
        original = "http://192.168.1.10:5244/d/光鸭云盘/a.mkv"
        resp = mock.Mock()
        resp.url = original
        with mock.patch.object(play_proxy.requests, "head", return_value=resp):
            assert mgr._resolve_http_redirect(original) == original

    def test_error_falls_back_to_original(self):
        mgr = _make_manager()
        original = "http://192.168.1.10:5244/d/a.mkv"
        with mock.patch.object(play_proxy.requests, "head", side_effect=Exception("boom")):
            assert mgr._resolve_http_redirect(original) == original


class TestPlayAccount123CodeZero:
    """code=0 不得被 `or -1` 短路误判为失败（2026-10-28 线上 bug 回归）。"""

    def test_login_success_with_code_zero(self, tmp_path, monkeypatch):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        acc = play_proxy.PlayAccount123("123", {"client_id": "cid", "client_secret": "sec"})
        resp = mock.Mock()
        resp.status_code = 200
        resp.json.return_value = {"code": 0, "message": "ok",
                                  "data": {"accessToken": "tok", "expiredAt": "2099-01-01 00:00:00"}}
        with mock.patch.object(play_proxy.requests, "post", return_value=resp):
            assert acc._login() is True
        assert acc._token == "tok"

    def test_login_failure_keeps_reported(self, tmp_path, monkeypatch):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        acc = play_proxy.PlayAccount123("123", {"client_id": "cid", "client_secret": "sec"})
        resp = mock.Mock()
        resp.status_code = 200
        resp.json.return_value = {"code": 401, "message": "bad credentials"}
        with mock.patch.object(play_proxy.requests, "post", return_value=resp):
            assert acc._login() is False
        assert "bad credentials" in acc._init_error

    def test_api_get_success_with_code_zero(self, tmp_path, monkeypatch):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        acc = play_proxy.PlayAccount123("123", {"client_id": "cid", "client_secret": "sec"})
        acc._token = "tok"
        acc._token_expire_ts = time.time() + 3600
        resp = mock.Mock()
        resp.status_code = 200
        resp.json.return_value = {"code": 0, "message": "ok",
                                  "data": {"downloadUrl": "http://vip-download-cdn.123259.com/x"}}
        with mock.patch.object(play_proxy.requests, "get", return_value=resp):
            data = acc._api_get("/api/v1/file/download_info", {"fileID": "1"})
        assert data == {"downloadUrl": "http://vip-download-cdn.123259.com/x"}


class TestPlayAccount123Web:
    """123 账密登录 Web 老接口（user.123pan.cn + www.123684.com/b/api，Redia 同链路）。"""

    @staticmethod
    def _fake_jwt(exp_offset=90 * 86400):
        import base64
        header = base64.urlsafe_b64encode(b'{"alg":"HS256","typ":"JWT"}').rstrip(b"=").decode()
        payload = base64.urlsafe_b64encode(
            json.dumps({"id": 1, "exp": time.time() + exp_offset}).encode()).rstrip(b"=").decode()
        return f"{header}.{payload}.sig"

    def _account(self, tmp_path, monkeypatch):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        return play_proxy.PlayAccount123("123", {"username": "13815131212", "password": "secret66"})

    def test_mode_web_when_password_set(self, tmp_path, monkeypatch):
        acc = self._account(tmp_path, monkeypatch)
        assert acc._mode == "web"
        assert acc.available is True

    def test_mode_open_when_only_client(self, tmp_path, monkeypatch):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        acc = play_proxy.PlayAccount123("123", {"client_id": "cid", "client_secret": "sec"})
        assert acc._mode == "open"

    def test_web_login_success_uses_jwt_exp(self, tmp_path, monkeypatch):
        acc = self._account(tmp_path, monkeypatch)
        jwt = self._fake_jwt()
        resp = mock.Mock()
        resp.status_code = 200
        resp.json.return_value = {"code": 0, "message": "ok", "data": {"accessToken": jwt}}
        with mock.patch.object(play_proxy.requests, "post", return_value=resp) as mp:
            assert acc._login() is True
        url = mp.call_args.args[0]
        assert "user.123pan.cn" in url and "sign_in" in url
        assert acc._token == jwt
        assert acc._token_expire_ts > time.time() + 80 * 86400

    def test_web_login_failure_reported(self, tmp_path, monkeypatch):
        acc = self._account(tmp_path, monkeypatch)
        resp = mock.Mock()
        resp.status_code = 200
        resp.json.return_value = {"code": 1, "message": "账号或密码错误"}
        with mock.patch.object(play_proxy.requests, "post", return_value=resp):
            assert acc._login() is False
        assert "账号或密码错误" in acc._init_error

    def test_web_locate_and_download(self, tmp_path, monkeypatch):
        acc = self._account(tmp_path, monkeypatch)
        acc._token, acc._token_expire_ts = "jwt", time.time() + 3600
        root = {"code": 0, "message": "ok", "data": {"Next": -1, "InfoList": [
            {"FileId": 10, "FileName": "电影", "Type": 1},
        ]}}
        sub = {"code": 0, "message": "ok", "data": {"Next": -1, "InfoList": [
            {"FileId": 99, "FileName": "Movie.mkv", "Type": 0, "Size": 123,
             "S3KeyFlag": "1-0", "Etag": "abc"},
        ]}}
        dl = {"code": 0, "message": "ok", "data": {"DownloadUrl": "https://web-pro2.cjjd18.com/download-v2/x"}}

        def fake_get(url, **kw):
            resp = mock.Mock()
            resp.status_code = 200
            resp.json.return_value = root if str(kw.get("params", {}).get("parentfileid")) == "0" else sub
            return resp
        with mock.patch.object(play_proxy.requests, "get", side_effect=fake_get), \
             mock.patch.object(play_proxy.requests, "post", return_value=mock.Mock(status_code=200, json=lambda: dl)) as mp:
            meta = acc.locate_file("电影/Movie.mkv")
            assert meta["file_id"] == "99" and meta["s3_key_flag"] == "1-0"
            url = acc.get_download_url("99")
        assert url == dl["data"]["DownloadUrl"]
        body = mp.call_args.kwargs.get("json") or mp.call_args.args[1]
        assert body["fileID"] == 99 and body["Size"] == 123 and body["FileName"] == "Movie.mkv"
        assert body["S3KeyFlag"] == "1-0" and body["Etag"] == "abc"


class TestPlayAccount123Unwrap:
    """123 中转页解包（cjjd18 params -> vip-download-cdn 210 -> cjjd19 最终流）。"""

    def test_unwrap_params_to_final_stream(self, tmp_path, monkeypatch):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        acc = play_proxy.PlayAccount123("123", {"username": "13815131212", "password": "secret66"})
        import base64
        real = "https://vip-download-cdn.123295.com/123-261/x/c-m9018?d_r=mvuun&t=1"
        params = base64.urlsafe_b64encode(real.encode()).rstrip(b"=").decode()
        dl = f"https://web-pro2.cjjd18.com/download-v2/?params={params}"
        final = "https://123-184-221-171-v3.pd1.cjjd19.com/vip-download-cdn.123295.com/.../c-m9018"
        resp = mock.Mock()
        resp.json.return_value = {"code": 0, "data": {"redirect_url": final}}
        with mock.patch.object(play_proxy.requests, "get", return_value=resp):
            assert acc._unwrap_download_url(dl) == final

    def test_unwrap_skips_direct_link(self, tmp_path, monkeypatch):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        acc = play_proxy.PlayAccount123("123", {"username": "13815131212", "password": "secret66"})
        direct = "https://vip-download-cdn.123295.com/123-748/.../c-m9006?bzs=..."
        assert acc._unwrap_download_url(direct) == direct

    def test_unwrap_falls_back_on_error(self, tmp_path, monkeypatch):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        acc = play_proxy.PlayAccount123("123", {"username": "13815131212", "password": "secret66"})
        import base64
        params = base64.urlsafe_b64encode(b"https://vip-download-cdn.123295.com/x").rstrip(b"=").decode()
        dl = f"https://web-pro2.cjjd18.com/download-v2/?params={params}"
        with mock.patch.object(play_proxy.requests, "get", side_effect=Exception("boom")):
            assert acc._unwrap_download_url(dl) == dl


class TestPlayAccountGuangya:
    """光鸭原生出链：逐级 fs_files 定位 fileId → get_res_download_url 拿 signedURL。"""

    def _make_acc(self, **conf):
        base = {"access_token": "at", "refresh_token": "rt"}
        base.update(conf)
        return play_proxy.PlayAccountGuangya("光鸭", base)

    def _mock_client(self, acc):
        client = mock.Mock()
        acc.client = client
        return client

    def test_available_requires_token(self):
        acc = play_proxy.PlayAccountGuangya("光鸭", {})
        assert not acc.available
        assert self._make_acc().available
        assert self._make_acc(access_token="").available  # 仅 refresh_token 也可用（自动续期）

    def test_locate_file_walks_dirs(self):
        acc = self._make_acc()
        client = self._mock_client(acc)

        def fs_files(parent_id="", page=0, page_size=100):
            assert page == 0
            if parent_id == "":
                return {"code": 0, "data": {"list": [
                    {"fileId": "d1", "fileName": "剧集", "resType": 2},
                ]}}
            if parent_id == "d1":
                return {"code": 0, "data": {"list": [
                    {"fileId": "d2", "fileName": "尚公主", "resType": 2},
                ]}}
            if parent_id == "d2":
                return {"code": 0, "data": {"list": [
                    {"fileId": "f9", "fileName": "S01E02.mkv", "fileSize": 1234, "resType": 1},
                ]}}
            return {"code": 0, "data": {"list": []}}

        client.fs_files.side_effect = fs_files
        meta = acc.locate_file("剧集/尚公主/S01E02.mkv")
        assert meta == {"file_id": "f9", "name": "S01E02.mkv", "size": 1234}

    def test_locate_file_strm_fallback(self):
        acc = self._make_acc()
        client = self._mock_client(acc)
        client.fs_files.return_value = {"code": 0, "data": {"list": [
            {"fileId": "f1", "fileName": "Movie.2024.mkv", "fileSize": 100, "resType": 1},
        ]}}
        meta = acc.locate_file("Movie.2024.strm")
        assert meta["file_id"] == "f1" and meta["name"] == "Movie.2024.mkv"

    def test_locate_file_missing_negative_cache(self):
        acc = self._make_acc()
        client = self._mock_client(acc)
        client.fs_files.return_value = {"code": 0, "data": {"list": []}}
        assert acc.locate_file("无此文件.mkv") is None
        calls = client.fs_files.call_count
        assert acc.locate_file("无此文件.mkv") is None
        assert client.fs_files.call_count == calls  # 负缓存命中，不再请求

    def test_locate_file_auth_error_sets_init_error(self):
        acc = self._make_acc()
        client = self._mock_client(acc)
        client.fs_files.side_effect = play_proxy.GuangyaAuthError("token 失效")
        assert acc.locate_file("a/b.mkv") is None
        assert "token 失效" in acc._init_error

    def test_get_download_url(self):
        acc = self._make_acc()
        client = self._mock_client(acc)
        client.get_download_url.return_value = ("https://guangyacdn.com/x?sign=1", "")
        assert acc.get_download_url("f9") == "https://guangyacdn.com/x?sign=1"
        client.get_download_url.assert_called_once_with("f9")

    def test_get_download_url_failure(self):
        acc = self._make_acc()
        client = self._mock_client(acc)
        client.get_download_url.return_value = ("", "配额不足")
        assert acc.get_download_url("f9") is None

    def test_manager_dispatch_and_cache(self, tmp_path, monkeypatch):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        mgr = PlayProxyManager()
        acc = self._make_acc()
        client = self._mock_client(acc)
        client.fs_files.return_value = {"code": 0, "data": {"list": [
            {"fileId": "f9", "fileName": "S01E02.mkv", "fileSize": 1, "resType": 1},
        ]}}
        client.get_download_url.return_value = ("https://guangyacdn.com/s01e02", "")
        mgr._accounts["光鸭"] = acc

        meta = {}
        url = mgr._resolve_account_url(["光鸭"], [], "S01E02.mkv", meta=meta)
        assert url == "https://guangyacdn.com/s01e02"
        assert meta["account"] == "光鸭(光鸭)"
        # 第二次命中直链缓存，不再调用 get_download_url
        url2 = mgr._resolve_account_url(["光鸭"], [], "S01E02.mkv")
        assert url2 == url
        assert client.get_download_url.call_count == 1

    def test_manager_dispatch_ignores_play_accounts(self, tmp_path, monkeypatch):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        mgr = PlayProxyManager()
        acc = self._make_acc()
        client = self._mock_client(acc)
        client.fs_files.return_value = {"code": 0, "data": {"list": [
            {"fileId": "f1", "fileName": "a.mkv", "fileSize": 1, "resType": 1},
        ]}}
        client.get_download_url.return_value = ("https://guangyacdn.com/a", "")
        mgr._accounts["光鸭"] = acc
        # 光鸭不支持 >> 秒传，play 账号被忽略仍直出
        url = mgr._resolve_account_url(["光鸭"], ["小号"], "a.mkv")
        assert url == "https://guangyacdn.com/a"


class TestGuangyaSpeedProbe:
    """光鸭限速探测：出链实测首段速度，低于阈值按映射顺序切换下一个光鸭账号。"""

    def _make_gy_acc(self, name, file_id, url):
        acc = play_proxy.PlayAccountGuangya(name, {"access_token": "at", "refresh_token": "rt"})
        client = mock.Mock()
        client.fs_files.return_value = {"code": 0, "data": {"list": [
            {"fileId": file_id, "fileName": "a.mkv", "fileSize": 1, "resType": 1},
        ]}}
        client.get_download_url.return_value = (url, "")
        acc.client = client
        return acc, client

    def _make_mgr(self, monkeypatch, tmp_path, probe_cfg=None):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        mgr = PlayProxyManager()
        if probe_cfg:
            mgr.config.update(probe_cfg)
        return mgr

    def test_probe_disabled_no_probe(self, tmp_path, monkeypatch):
        mgr = self._make_mgr(monkeypatch, tmp_path)
        acc, _ = self._make_gy_acc("大号", "f1", "https://cdn/big")
        mgr._accounts["大号"] = acc
        with mock.patch.object(mgr, "_probe_guangya_speed") as probe:
            assert mgr._resolve_account_url(["大号"], [], "a.mkv") == "https://cdn/big"
            probe.assert_not_called()

    def test_slow_account_falls_to_next(self, tmp_path, monkeypatch):
        mgr = self._make_mgr(monkeypatch, tmp_path, {
            "guangya_speed_probe_enabled": True,
            "guangya_speed_probe_min_kbps": 1024,
        })
        big, big_client = self._make_gy_acc("大号", "f1", "https://cdn/big")
        small, small_client = self._make_gy_acc("小号", "f2", "https://cdn/small")
        mgr._accounts["大号"] = big
        mgr._accounts["小号"] = small
        with mock.patch.object(mgr, "_probe_guangya_speed", side_effect=[100.0, 5000.0]) as probe:
            meta = {}
            # thresholds 非空禁用随机打乱，保证按「大号 → 小号」顺序探测（大号限速切小号）
            url = mgr._resolve_account_url(["大号", "小号"], [], "a.mkv", meta=meta, thresholds=[None, None])
            assert url == "https://cdn/small"
            assert meta["account"] == "小号(光鸭)"
            assert probe.call_count == 2
        # 大号已标记限速：后续请求直接跳过，不再出链/探测
        big_client.get_download_url.reset_mock()
        with mock.patch.object(mgr, "_probe_guangya_speed", return_value=5000.0) as probe2:
            url2 = mgr._resolve_account_url(["大号", "小号"], [], "a.mkv", thresholds=[None, None])
            assert url2 == "https://cdn/small"
            big_client.get_download_url.assert_not_called()
            probe2.assert_not_called()  # 小号链接走缓存，无需探测

    def test_probe_pass_caches_url(self, tmp_path, monkeypatch):
        mgr = self._make_mgr(monkeypatch, tmp_path, {
            "guangya_speed_probe_enabled": True,
            "guangya_speed_probe_min_kbps": 1024,
        })
        acc, client = self._make_gy_acc("光鸭", "f1", "https://cdn/a")
        mgr._accounts["光鸭"] = acc
        with mock.patch.object(mgr, "_probe_guangya_speed", return_value=3000.0) as probe:
            assert mgr._resolve_account_url(["光鸭"], [], "a.mkv") == "https://cdn/a"
            assert probe.call_count == 1
            # 缓存命中不再探测、不再出链
            assert mgr._resolve_account_url(["光鸭"], [], "a.mkv") == "https://cdn/a"
            assert probe.call_count == 1
            assert client.get_download_url.call_count == 1

    def test_probe_error_treated_as_pass(self, tmp_path, monkeypatch):
        mgr = self._make_mgr(monkeypatch, tmp_path, {
            "guangya_speed_probe_enabled": True,
        })
        acc, _ = self._make_gy_acc("光鸭", "f1", "https://cdn/a")
        mgr._accounts["光鸭"] = acc
        with mock.patch.object(mgr, "_probe_guangya_speed", return_value=None):
            assert mgr._resolve_account_url(["光鸭"], [], "a.mkv") == "https://cdn/a"

    def test_probe_calc(self, tmp_path, monkeypatch):
        """_probe_guangya_speed 的速率计算与中断逻辑（mock requests）。"""
        mgr = self._make_mgr(monkeypatch, tmp_path, {
            "guangya_speed_probe_bytes": 128 * 1024,
            "guangya_speed_probe_timeout": 30,
        })
        resp = mock.Mock()
        resp.status_code = 206
        resp.iter_content = lambda chunk: iter([b"x" * (64 * 1024)] * 4)
        resp.__enter__ = lambda s: s
        resp.__exit__ = lambda s, *a: False
        with mock.patch.object(play_proxy.requests, "get", return_value=resp):
            kbps = mgr._probe_guangya_speed("https://cdn/x")
            assert kbps is not None and kbps > 0


class TestClientGuangyaDownloadUrl:
    """ClientGuangya.get_download_url 的响应解析（signedURL 优先，downloadUrl 兜底）。"""

    def _client(self):
        from app.api_guangya import ClientGuangya
        return ClientGuangya("at", "rt")

    def test_signed_url_preferred(self):
        c = self._client()
        with mock.patch.object(c, "_post", return_value={
            "code": 0,
            "data": {"signedURL": "https://cdn/signed", "downloadUrl": "https://cdn/plain"},
        }) as mp:
            url, err = c.get_download_url("f1")
        assert url == "https://cdn/signed" and err == ""
        assert mp.call_args.args[0] == "/nd.bizuserres.s/v1/get_res_download_url"
        assert mp.call_args.args[1] == {"fileId": "f1"}

    def test_download_url_fallback(self):
        c = self._client()
        with mock.patch.object(c, "_post", return_value={
            "code": 0, "data": {"downloadUrl": "https://cdn/plain"},
        }):
            url, err = c.get_download_url("f1")
        assert url == "https://cdn/plain"

    def test_api_error(self):
        c = self._client()
        with mock.patch.object(c, "_post", return_value={"code": 500, "msg": "boom"}):
            url, err = c.get_download_url("f1")
        assert url == "" and "boom" in err

    def test_empty_file_id(self):
        c = self._client()
        url, err = c.get_download_url("")
        assert url == "" and err

    def test_auth_error_propagates(self):
        from app.api_guangya import GuangyaAuthError
        c = self._client()
        with mock.patch.object(c, "_post", side_effect=GuangyaAuthError("失效")):
            try:
                c.get_download_url("f1")
            except GuangyaAuthError:
                return
            raise AssertionError("GuangyaAuthError 应向上抛出")


class TestPlayingSessions:
    """「播放中」标记：僵死会话过滤 + 会话时间解析。"""

    def _mgr(self, monkeypatch, sessions):
        mgr = PlayProxyManager()
        mgr.config = {"emby_servers": [{"switch": True, "host": "http://emby", "api_key": "k"}]}
        monkeypatch.setattr(mgr, "_get_emby_sessions", lambda host, key: sessions)
        return mgr

    def test_fresh_session_kept(self, monkeypatch):
        from datetime import datetime, timezone, timedelta
        recent = (datetime.now(timezone.utc) - timedelta(minutes=3)).strftime("%Y-%m-%dT%H:%M:%S.0000000Z")
        mgr = self._mgr(monkeypatch, [
            {"NowPlayingItem": {"Id": "100"}, "UserName": "lu", "LastActivityDate": recent},
        ])
        assert mgr.playing_sessions() == [{"item_id": "100", "user": "lu"}]
        assert mgr.playing_item_ids() == {"100"}

    def test_stale_session_filtered(self, monkeypatch):
        """昨天残留的会话（客户端被强杀）不再算在播。"""
        from datetime import datetime, timezone, timedelta
        old = (datetime.now(timezone.utc) - timedelta(hours=13)).strftime("%Y-%m-%dT%H:%M:%S.0000000Z")
        mgr = self._mgr(monkeypatch, [
            {"NowPlayingItem": {"Id": "100"}, "UserName": "alice", "LastActivityDate": old},
        ])
        assert mgr.playing_sessions() == []
        assert mgr.playing_item_ids() == set()

    def test_mixed_fresh_and_stale(self, monkeypatch):
        from datetime import datetime, timezone, timedelta
        fresh = (datetime.now(timezone.utc) - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
        old = (datetime.now(timezone.utc) - timedelta(hours=5)).strftime("%Y-%m-%dT%H:%M:%SZ")
        mgr = self._mgr(monkeypatch, [
            {"NowPlayingItem": {"Id": "200"}, "UserName": "a", "LastActivityDate": old},
            {"NowPlayingItem": {"Id": "100"}, "UserName": "lu", "LastActivityDate": fresh},
            {"NowPlayingItem": {}, "UserName": "idle", "LastActivityDate": fresh},  # 无在播项
        ])
        assert mgr.playing_sessions() == [{"item_id": "100", "user": "lu"}]

    def test_missing_activity_date_kept(self, monkeypatch):
        """会话不带 LastActivityDate（老版本 Emby）时保守保留。"""
        mgr = self._mgr(monkeypatch, [{"NowPlayingItem": {"Id": "100"}, "UserName": "lu"}])
        assert mgr.playing_item_ids() == {"100"}

    def test_parse_emby_dt_seven_digits(self):
        dt = play_proxy.PlayProxyManager._parse_emby_dt("2026-10-30T01:20:33.0000000Z")
        assert dt is not None and dt.year == 2026 and dt.tzinfo is not None
        assert play_proxy.PlayProxyManager._parse_emby_dt("") is None
        assert play_proxy.PlayProxyManager._parse_emby_dt("not-a-date") is None

    def test_no_enabled_server(self, monkeypatch):
        mgr = PlayProxyManager()
        mgr.config = {"emby_servers": [{"switch": False, "host": "h", "api_key": "k"}]}
        assert mgr.playing_sessions() == []


class TestPlayingMarkPredicate:
    """访问记录「播放中」判定：item + 用户双匹配（别人在播同片不误标我的历史记录）。"""

    @staticmethod
    def _is_playing(record, sessions):
        rec_item = record.get('item_id') or ''
        rec_user = str(record.get('user') or '').strip().lower()
        return any(
            p['item_id'] == rec_item
            and (not p['user'] or not rec_user or p['user'].strip().lower() == rec_user)
            for p in sessions
        )

    def test_other_user_playing_same_item_does_not_mark(self):
        sessions = [{"item_id": "100", "user": "lu"}]
        assert not self._is_playing({"item_id": "100", "user": "alice"}, sessions)
        assert self._is_playing({"item_id": "100", "user": "lu"}, sessions)
        # 大小写不敏感
        assert self._is_playing({"item_id": "100", "user": "LU"}, sessions)

    def test_empty_user_falls_back_to_item_match(self):
        sessions = [{"item_id": "100", "user": "lu"}]
        # 记录未识别出用户时保持原 item 匹配行为
        assert self._is_playing({"item_id": "100", "user": ""}, sessions)
        # 会话无用户名（异常数据）同样保守匹配
        assert self._is_playing({"item_id": "100", "user": "alice"},
                                [{"item_id": "100", "user": ""}])


class TestGuangyaDispatchNo115Fallback:
    """映射源全是 123/光鸭时不落入 115 逻辑（避免「无可用 115 源账号」噪音）。"""

    def test_pure_guangya_failure_returns_none(self, tmp_path, monkeypatch):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        mgr = PlayProxyManager()
        acc = play_proxy.PlayAccountGuangya("光鸭", {"access_token": "at", "refresh_token": "rt"})
        client = mock.Mock()
        client.fs_files.return_value = {"code": 0, "data": {"list": []}}
        acc.client = client
        mgr._accounts["光鸭"] = acc
        called = []
        monkeypatch.setattr(mgr, "_resolve_115_url", lambda *a, **k: called.append(1) or "X")
        assert mgr._resolve_account_url(["光鸭"], [], "不存在.mkv") is None
        assert called == []  # 未触碰 115 逻辑

    def test_mixed_src_still_falls_to_115(self, tmp_path, monkeypatch):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        mgr = PlayProxyManager()
        acc = play_proxy.PlayAccountGuangya("光鸭", {"access_token": "at", "refresh_token": "rt"})
        client = mock.Mock()
        client.fs_files.return_value = {"code": 0, "data": {"list": []}}
        acc.client = client
        mgr._accounts["光鸭"] = acc
        acc115 = mock.Mock()
        acc115.cloud = "115"
        mgr._accounts["主号"] = acc115
        called = []
        monkeypatch.setattr(mgr, "_resolve_115_url", lambda *a, **k: called.append(1) or "X")
        assert mgr._resolve_account_url(["光鸭", "主号"], [], "a.mkv") == "X"
        assert called == [1]


class TestGuangyaFsFilesNoFilter:
    """fs_files 请求不再带 resType=2（服务端会当成只看文件夹过滤，纯文件目录返回空）。"""

    def test_payload_has_no_restype_filter(self):
        from app.api_guangya import ClientGuangya
        c = ClientGuangya("at", "rt")
        captured = {}
        def fake_post(paths, payload):
            captured["payload"] = payload
            return {"code": 0, "data": {"list": []}}
        with mock.patch.object(c, "_post_first_available", side_effect=fake_post):
            c.fs_files(parent_id="123", page=0, page_size=100)
        assert "resType" not in captured["payload"]
        assert captured["payload"]["needSubFolderStat"] is True


class TestUnknownAccountName:
    """映射引用未配置的账号名（笔误）：明确告警且不落入 115 逻辑。"""

    def test_unknown_name_warns_and_skips(self, tmp_path, monkeypatch, caplog):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        mgr = PlayProxyManager()
        mgr._accounts["光鸭"] = play_proxy.PlayAccountGuangya("光鸭", {"access_token": "at"})
        called = []
        monkeypatch.setattr(mgr, "_resolve_115_url", lambda *a, **k: called.append(1))
        with caplog.at_level("WARNING", logger="play_proxy"):
            assert mgr._resolve_account_url(["光鸭云盘"], [], "a.mkv") is None
        assert called == []
        assert any("未配置的账号" in r.getMessage() and "光鸭云盘" in r.getMessage()
                   for r in caplog.records)

    def test_unknown_mixed_with_115_still_runs_115(self, tmp_path, monkeypatch, caplog):
        monkeypatch.setattr(play_proxy, "CONFIG_DIR", str(tmp_path))
        mgr = PlayProxyManager()
        acc115 = mock.Mock()
        acc115.cloud = "115"
        mgr._accounts["主号"] = acc115
        monkeypatch.setattr(mgr, "_resolve_115_url", lambda *a, **k: "X")
        with caplog.at_level("WARNING", logger="play_proxy"):
            assert mgr._resolve_account_url(["写错了", "主号"], [], "a.mkv") == "X"
        assert any("未配置的账号" in r.getMessage() for r in caplog.records)


class TestNormalizeVideoStem:
    def test_strip_quality_tail(self):
        assert play_proxy._normalize_video_stem("一瓯春.2026.S01E01.第1集.DV") == \
            play_proxy._normalize_video_stem("一瓯春.2026.S01E01.第1集")

    def test_movie_quality_tokens(self):
        assert play_proxy._normalize_video_stem("749局.2024.1080p.WEB-DL.H264.AAC") == "749局2024"

    def test_episode_token_preserved(self):
        assert "s01e01" in play_proxy._normalize_video_stem("一瓯春.2026.S01E01.第1集.DV")


def _make_fuzzy_account(dir_items):
    """构造 PlayAccount115：mock 掉网盘调用，dir_cid 恒真，列目录返回给定文件。"""
    from app.play_proxy import PlayAccount115
    acc = PlayAccount115("主号", {"cookie": "x"})
    acc.resolve_dir_cid = lambda *a, **k: "123"
    client = mock.Mock()
    client.list_folder_items.return_value = {
        "success": True,
        "items": [
            {"is_dir": False, "name": n, "id": f"id-{n}", "pickcode": f"pc-{n}", "size": 100, "sha1": "ab"}
            for n in dir_items
        ],
    }
    acc.client = client
    return acc


class TestLocateFileFuzzy:
    def test_episode_match_with_quality_tail(self):
        acc = _make_fuzzy_account(["一瓯春.2026.S01E01.第1集.mkv", "一瓯春.2026.S01E02.第2集.mkv"])
        meta = acc.locate_file_fuzzy("电视剧/国产剧/一瓯春 (2026)/Season 1/一瓯春.2026.S01E01.第1集.DV.mkv")
        assert meta and meta["name"] == "一瓯春.2026.S01E01.第1集.mkv"

    def test_episode_match_4digit(self):
        acc = _make_fuzzy_account(["名侦探柯南.S01E1155.mkv", "名侦探柯南.S01E1156.mkv"])
        meta = acc.locate_file_fuzzy("动漫/日漫/名侦探柯南/Season 1/名侦探柯南.S01E1155.DV.mkv")
        assert meta and meta["name"] == "名侦探柯南.S01E1155.mkv"

    def test_movie_norm_match(self):
        acc = _make_fuzzy_account(["749局.2024.mkv"])
        meta = acc.locate_file_fuzzy("电影/国产电影/749局 (2024)/749局.2024.1080p.WEB-DL.H264.AAC.mkv")
        assert meta and meta["name"] == "749局.2024.mkv"

    def test_single_candidate_fallback(self):
        acc = _make_fuzzy_account(["某电影.2024.mkv"])
        meta = acc.locate_file_fuzzy("电影/未分类/某电影 (2024)/完全不同名.mkv")
        assert meta and meta["name"] == "某电影.2024.mkv"

    def test_no_match_returns_none(self):
        acc = _make_fuzzy_account(["甲.S01E01.mkv", "乙.S01E02.mkv"])
        assert acc.locate_file_fuzzy("电视剧/x/丙 (2025)/Season 1/丙.S01E01.mkv") is None

    def test_strm_target_matches_video(self):
        acc = _make_fuzzy_account(["一瓯春.2026.S01E01.第1集.mkv"])
        meta = acc.locate_file_fuzzy("电视剧/国产剧/一瓯春 (2026)/Season 1/一瓯春.2026.S01E01.第1集.DV.strm")
        assert meta and meta["name"] == "一瓯春.2026.S01E01.第1集.mkv"

    def test_non_video_target_skipped(self):
        acc = _make_fuzzy_account(["show.mkv"])
        assert acc.locate_file_fuzzy("电视剧/x/show (2025)/Season 1/poster.jpg") is None

    def test_negative_cache(self):
        acc = _make_fuzzy_account(["a.S01E01.mkv", "b.S01E02.mkv"])
        assert acc.locate_file_fuzzy("x/丙.S01E01.mkv") is None
        acc.client.list_folder_items.reset_mock()
        assert acc.locate_file_fuzzy("x/丙.S01E01.mkv") is None
        acc.client.list_folder_items.assert_not_called()


class TestGuangyaFallback115:
    def _mgr(self, monkeypatch, fallback_name="主号"):
        mgr = PlayProxyManager.__new__(PlayProxyManager)
        mgr._accounts = {}
        mgr._url_cache = _TTLCache()
        mgr.config = {"guangya_fallback_115_account": fallback_name, "url_cache_expire": 1800}
        return mgr

    def test_fallback_disabled_by_default(self):
        mgr = self._mgr(None, fallback_name="")
        gy = mock.Mock(); gy.cloud = "guangya"; gy.name = "光鸭"
        assert mgr._try_guangya_fallback_115(gy, "电视剧/x/a.mkv", "UA") is None

    def test_fallback_hit(self):
        mgr = self._mgr(None)
        acc115 = mock.Mock()
        acc115.cloud = "115"
        acc115.available = True
        acc115.name = "主号"
        acc115.locate_file_fuzzy.return_value = {"pickcode": "pc1", "name": "a.mkv"}
        acc115.get_download_url.return_value = "http://115cdn/x"
        mgr._accounts["主号"] = acc115
        gy = mock.Mock(); gy.cloud = "guangya"; gy.name = "光鸭"
        meta = {}
        url = mgr._try_guangya_fallback_115(gy, "电视剧/x/a.DV.mkv", "UA", meta)
        assert url == "http://115cdn/x"
        assert meta["account"] == "主号(115劫持)"

    def test_fallback_miss_returns_none(self):
        mgr = self._mgr(None)
        acc115 = mock.Mock()
        acc115.cloud = "115"
        acc115.available = True
        acc115.locate_file_fuzzy.return_value = None
        mgr._accounts["主号"] = acc115
        gy = mock.Mock(); gy.cloud = "guangya"; gy.name = "光鸭"
        assert mgr._try_guangya_fallback_115(gy, "电视剧/x/a.mkv", "UA") is None

    def test_fallback_account_not_configured(self):
        mgr = self._mgr(None, fallback_name="不存在")
        gy = mock.Mock(); gy.cloud = "guangya"; gy.name = "光鸭"
        assert mgr._try_guangya_fallback_115(gy, "a.mkv", "UA") is None

    def test_dispatch_order_fallback_before_guangya(self, monkeypatch):
        """_resolve_account_url 光鸭分支：劫持成功则不再走光鸭出链。"""
        mgr = self._mgr(None)
        gy = mock.Mock(); gy.cloud = "guangya"; gy.name = "光鸭"; gy.available = True
        mgr._accounts["光鸭"] = gy
        calls = []
        monkeypatch.setattr(mgr, "_try_guangya_fallback_115",
                            lambda *a, **k: calls.append("fb") or "http://115/x")
        monkeypatch.setattr(mgr, "_resolve_guangya_url",
                            lambda *a, **k: calls.append("gy") or "http://gy/x")
        assert mgr._resolve_account_url(["光鸭"], [], "a.mkv") == "http://115/x"
        assert calls == ["fb"]

    def test_dispatch_falls_back_to_guangya_on_miss(self, monkeypatch):
        mgr = self._mgr(None)
        gy = mock.Mock(); gy.cloud = "guangya"; gy.name = "光鸭"; gy.available = True
        mgr._accounts["光鸭"] = gy
        calls = []
        monkeypatch.setattr(mgr, "_try_guangya_fallback_115",
                            lambda *a, **k: calls.append("fb") or None)
        monkeypatch.setattr(mgr, "_resolve_guangya_url",
                            lambda *a, **k: calls.append("gy") or ("http://gy/x", False, None))
        assert mgr._resolve_account_url(["光鸭"], [], "a.mkv") == "http://gy/x"
        assert calls == ["fb", "gy"]


class TestFuzzyEmojiMarks:
    def test_duck_vs_cloud_emoji(self):
        """光鸭版 xxx.🦆.mp4 vs 115版 xxx.☁️.mkv：emoji 标记差异必须命中。"""
        acc = _make_fuzzy_account(["两京十五日.2026.S01E01.第1集.☁️.mkv",
                                   "两京十五日.2026.S01E02.第2集.☁️.mkv"])
        meta = acc.locate_file_fuzzy(
            "电视剧/国产剧/两京十五日 (2026) {tmdb-203483}/Season 1/两京十五日.2026.S01E01.第1集.🦆.mp4")
        assert meta and meta["name"] == "两京十五日.2026.S01E01.第1集.☁️.mkv"

    def test_emoji_norm_stripped(self):
        assert play_proxy._normalize_video_stem("两京十五日.2026.S01E01.第1集.🦆") == \
            play_proxy._normalize_video_stem("两京十五日.2026.S01E01.第1集.☁️")

    def test_japanese_title_preserved(self):
        """日漫假名不能被剥掉。"""
        n = play_proxy._normalize_video_stem("からかい上手の高木さん.S01E01")
        assert "からかい" in n and "さん" in n


class TestDirCidPersist:
    """115 目录路径 -> cid 映射的磁盘持久化（容器重启后冷启动免逐级列目录）。"""

    def _make_store(self, tmp_path):
        from app.play_proxy import _DirCidStore
        return _DirCidStore(path=str(tmp_path / "dir_cid.json"))

    def _make_account(self, store=None):
        from app.play_proxy import PlayAccount115
        return PlayAccount115("主号", {"cookie": "x"}, dir_store=store)

    class _BoomClient:
        def list_folder_items(self, *a, **k):
            raise AssertionError("缓存命中时不应发起列目录")

    def test_loads_persisted_entries_on_init(self, tmp_path):
        store = self._make_store(tmp_path)
        store.set("主号", "av/剧集", "cid999", ttl=3600)
        acc = self._make_account(store)
        acc.client = self._BoomClient()
        assert acc.resolve_dir_cid("av/剧集") == "cid999"
        assert acc.resolve_dir_cid("AV/剧集") == "cid999"  # 大小写不敏感

    def test_expired_entries_skipped_and_cleaned(self, tmp_path):
        store = self._make_store(tmp_path)
        store.set("主号", "old", "cid1", ttl=60)
        store._data["主号"]["old"]["exp"] = time.time() - 10
        assert store.get("主号", "old") is None
        loaded = store.load_account("主号")
        assert loaded == {}
        assert "old" not in (store._data.get("主号") or {})

    def test_memory_miss_falls_back_to_disk(self, tmp_path):
        store = self._make_store(tmp_path)
        store.set("主号", "电影", "cid7", ttl=3600)
        acc = self._make_account(store)
        acc._dir_cid_cache.clear()  # 模拟内存 TTL 过期
        acc.client = self._BoomClient()
        assert acc.resolve_dir_cid("电影") == "cid7"
        assert acc._dir_cid_cache.get("电影") == "cid7"  # 回填内存

    def test_resolve_persists_to_disk_and_survives_reload(self, tmp_path):
        store = self._make_store(tmp_path)
        acc = self._make_account(store)

        class FakeClient:
            def list_folder_items(self, cid, offset=0, limit=200):
                return {"success": True, "items": [{"is_dir": True, "name": "电影", "id": "555"}]}

        acc.client = FakeClient()
        assert acc.resolve_dir_cid("电影") == "555"
        ent = store.get("主号", "电影")
        assert ent and ent[0] == "555"
        # 模拟重启：新 store + 新账号对象，直接命中、不列目录
        acc2 = self._make_account(self._make_store(tmp_path))
        acc2.client = self._BoomClient()
        assert acc2.resolve_dir_cid("电影") == "555"

    def test_stale_dir_cid_invalidated_and_retried(self, tmp_path):
        """目录被删/重建后旧 cid 失效（API 报错）：locate_file 清缓存重解析一次，命中新 cid。"""
        store = self._make_store(tmp_path)
        store.set("主号", "剧", "old-cid", ttl=3600)
        acc = self._make_account(store)

        class FakeClient:
            def list_folder_items(self, cid, offset=0, limit=200):
                if cid == "old-cid":
                    return {"success": False, "message": "目录不存在"}  # 旧 cid 已失效（API 报错）
                if cid == "0":
                    return {"success": True, "items": [{"is_dir": True, "name": "剧", "id": "new-cid"}]}
                if cid == "new-cid":
                    return {"success": True, "items": [{
                        "is_dir": False, "name": "a.mkv", "id": "f1",
                        "sha1": "S1", "size": 1, "pickcode": "p1",
                    }]}
                return {"success": True, "items": []}

        acc.client = FakeClient()
        meta = acc.locate_file("剧/a.mkv")
        assert meta and meta["pickcode"] == "p1"
        assert store.get("主号", "剧")[0] == "new-cid"  # 缓存已刷新为新 cid

    def test_strm_fallback_does_not_trigger_stale_retry(self, tmp_path):
        """.strm 在云端只有同名 .mkv：找 .strm 失败（目录有效）不应误触发逐级重解析。"""
        store = self._make_store(tmp_path)
        store.set("主号", "剧", "dir1", ttl=3600)
        acc = self._make_account(store)
        calls = []

        class FakeClient:
            def list_folder_items(self, cid, offset=0, limit=200):
                calls.append(cid)
                if cid == "dir1":
                    return {"success": True, "items": [{
                        "is_dir": False, "name": "foo.mkv", "id": "f1",
                        "sha1": "S1", "size": 1, "pickcode": "p1",
                    }]}
                return {"success": True, "items": []}

        acc.client = FakeClient()
        meta = acc.locate_file("剧/foo.strm")
        assert meta and meta["name"] == "foo.mkv"
        # 磁盘缓存命中时，不应因 .strm 找不到而清缓存重新逐级列目录（否则会去列根目录 "0"）
        assert "0" not in calls
        # 单次扫描即可命中 .strm 对应的 .mkv，不再列两次目录
        assert calls == ["dir1"]


class TestPlayProxySpeedOptimizations:
    """播放代理极速优化回归测试：单次扫描+兄弟缓存、多级目录前缀缓存、副本缓存、Singleflight、下一集预热。"""

    def test_strm_single_pass_and_sibling_episode_cache(self, tmp_path):
        from app.play_proxy import PlayAccount115, _DirCidStore
        store = _DirCidStore(path=str(tmp_path / "dir_cid.json"))
        store.set("主号", "剧/庆余年/Season 1", "s1cid", ttl=3600)
        acc = PlayAccount115("主号", {"cookie": "x"}, dir_store=store)
        calls = []

        class FakeClient:
            def list_folder_items(self, cid, offset=0, limit=200):
                calls.append(cid)
                return {
                    "success": True,
                    "items": [
                        {"is_dir": False, "name": "庆余年.S01E01.mkv", "id": "f1", "sha1": "S1", "size": 100, "pickcode": "pc1"},
                        {"is_dir": False, "name": "庆余年.S01E02.mkv", "id": "f2", "sha1": "S2", "size": 200, "pickcode": "pc2"},
                    ],
                }

        acc.client = FakeClient()
        m1 = acc.locate_file("剧/庆余年/Season 1/庆余年.S01E01.strm")
        assert m1 and m1["pickcode"] == "pc1"
        assert calls == ["s1cid"]  # 仅列一次目录

        # 换播下一集（无论 .strm 还是 .mkv）直接命中同目录兄弟缓存，0 次 API
        m2 = acc.locate_file("剧/庆余年/Season 1/庆余年.S01E02.strm")
        assert m2 and m2["pickcode"] == "pc2"
        assert calls == ["s1cid"]

    def test_dir_cid_prefix_cache_reuses_parent_for_sibling_series(self, tmp_path):
        from app.play_proxy import PlayAccount115, _DirCidStore
        store = _DirCidStore(path=str(tmp_path / "dir_cid.json"))
        acc = PlayAccount115("主号", {"cookie": "x"}, dir_store=store)
        calls = []
        tree = {
            "0": [{"is_dir": True, "name": "剧集", "id": "c_tv"}],
            "c_tv": [{"is_dir": True, "name": "国产剧", "id": "c_cn"}],
            "c_cn": [
                {"is_dir": True, "name": "庆余年", "id": "c_qyn"},
                {"is_dir": True, "name": "长相思", "id": "c_cxs"},
            ],
            "c_qyn": [{"is_dir": True, "name": "Season 1", "id": "c_qyn_s1"}],
            "c_cxs": [{"is_dir": True, "name": "Season 1", "id": "c_cxs_s1"}],
        }

        class FakeClient:
            def list_folder_items(self, cid, offset=0, limit=200):
                calls.append(cid)
                return {"success": True, "items": tree.get(cid, [])}

        acc.client = FakeClient()
        assert acc.resolve_dir_cid("剧集/国产剧/庆余年/Season 1") == "c_qyn_s1"
        assert calls == ["0", "c_tv", "c_cn", "c_qyn"]

        calls.clear()
        # 换同库另一部剧：首趟扫描「剧集/国产剧」(c_cn) 已顺带预填兄弟目录「长相思」(c_cxs)，
        # 直接从 c_cxs 续查 Season 1，连 c_cn 也不必重列
        assert acc.resolve_dir_cid("剧集/国产剧/长相思/Season 1") == "c_cxs_s1"
        assert calls == ["c_cxs"]

    def test_second_transfer_preserves_file_meta_cache_and_caches_play_copy(self):
        from app.play_proxy import PlayAccount115
        src = PlayAccount115("主号", {"cookie": "a"})
        dst = PlayAccount115("小号", {"cookie": "b"})
        list_calls = []

        class FakeClient:
            p115_client = object()

            def list_folder_items(self, cid, offset=0, limit=200):
                list_calls.append(cid)
                return {"success": True, "items": []}

            def check_file_exists(self, sha1, size, name, target="", file_path=None, range_reader=None):
                return {"success": True, "can_transfer": True, "pickcode": "copy_pc", "file_id": "copy_id"}

        src.client = FakeClient()
        dst.client = FakeClient()
        dst._file_meta_cache.set("other/show.mkv", {"pickcode": "keep_me"}, 300)

        meta = {"name": "ep1.mkv", "sha1": "ABC", "size": 1024, "pickcode": "src_pc"}
        res = dst.second_transfer_from(src, meta, "play_cid")
        assert res and res["pickcode"] == "copy_pc" and not res["reused"]
        # 不再清空其他文件元数据缓存
        assert dst._file_meta_cache.get("other/show.mkv") == {"pickcode": "keep_me"}

        # 再次查播放副本直接命中 _play_copy_cache，不再列目录
        prev_calls = len(list_calls)
        reused = dst.find_play_copy("play_cid", "ep1.mkv", 1024)
        assert reused and reused["pickcode"] == "copy_pc"
        assert len(list_calls) == prev_calls

    def test_singleflight_coalesces_concurrent_resolves(self):
        import threading as _threading
        mgr = PlayProxyManager()
        resolve_count = 0
        count_lock = _threading.Lock()

        def slow_resolve(server_conf, item_id, user_agent="", meta=None, media_source_id=""):
            nonlocal resolve_count
            with count_lock:
                resolve_count += 1
            time.sleep(0.15)
            if meta is not None:
                meta["account"] = "小号"
            return "https://cdn.example/video.mkv"

        mgr._resolve_play_url_uncached_flight = slow_resolve
        results = []
        metas = [{}, {}, {}]
        barrier = _threading.Barrier(3)

        def worker(idx):
            barrier.wait()
            u = mgr.resolve_play_url({"host": "http://emby:8096", "api_key": "k"}, "1001", user_agent="Infuse", meta=metas[idx])
            results.append(u)

        threads = [_threading.Thread(target=worker, args=(i,)) for i in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5)
        mgr.shutdown()

        assert resolve_count == 1
        assert results == ["https://cdn.example/video.mkv"] * 3
        assert all(m.get("account") == "小号" for m in metas)

    def test_next_episode_prewarm_populates_url_cache_without_cascade(self, tmp_path):
        from app.play_proxy import PlayAccount115, _DirCidStore
        store = _DirCidStore(path=str(tmp_path / "dir_cid.json"))
        store.set("主号", "剧/S1", "s1cid", ttl=3600)
        src = PlayAccount115("主号", {"cookie": "x"}, dir_store=store)
        dl_calls = []

        class FakeClient:
            p115_client = object()

            def list_folder_items(self, cid, offset=0, limit=200):
                return {
                    "success": True,
                    "items": [
                        {"is_dir": False, "name": "Demo.S01E01.mkv", "id": "f1", "sha1": "S1", "size": 100, "pickcode": "pc1"},
                        {"is_dir": False, "name": "Demo.S01E02.mkv", "id": "f2", "sha1": "S2", "size": 200, "pickcode": "pc2"},
                        {"is_dir": False, "name": "Demo.S01E03.mkv", "id": "f3", "sha1": "S3", "size": 300, "pickcode": "pc3"},
                    ],
                }

        src.client = FakeClient()
        src.get_download_url = lambda pc, user_agent="": dl_calls.append(pc) or f"https://cdn.example/{pc}"

        mgr = PlayProxyManager()
        mgr.config = {"url_cache_expire": 1800, "prewarm_next_episode": True, "prewarm_delay_seconds": 0}
        mgr._accounts = {"主号": src}
        out_meta = {}
        u1 = mgr._resolve_115_url(["主号"], [], "剧/S1/Demo.S01E01.strm", user_agent="Infuse", out_meta=out_meta)
        mgr._flush_bg(timeout=5)
        mgr.shutdown()

        assert u1 == "https://cdn.example/pc1"
        # E02 已被后台预热进 _url_cache，且不会级联预热 E03
        assert mgr._url_cache.get("url:主号:pc2:Infuse") == "https://cdn.example/pc2"
        assert mgr._url_cache.get("url:主号:pc3:Infuse") is None
        assert dl_calls == ["pc1", "pc2"]

    def test_http_session_pool_reused(self):
        s1 = play_proxy._get_http_session()
        s2 = play_proxy._get_http_session()
        assert s1 is s2
        assert "https://" in s1.adapters and "http://" in s1.adapters


class TestPlayProxyRiskControl:
    """115 与播放代理 5 项风控机制回归测试。"""

    def test_account_circuit_breaker_escalates_and_skips_play_account(self):
        from app.play_proxy import PlayAccount115
        src = PlayAccount115("主号", {"cookie": "a"})
        play = PlayAccount115("小号", {"cookie": "b"})
        src.client = mock.Mock(p115_client=object())
        play.client = mock.Mock(p115_client=object())
        src.get_download_url = lambda pc, user_agent="": f"https://cdn/src/{pc}"

        # 触发严重风控（405）-> 退避阶梯 120 -> 300 -> 900
        assert play.mark_risk_event("download_url 405", severe=True) == 120.0
        assert play.is_risk_cooled_down()
        assert play.mark_risk_event("download_url 405", severe=True) == 300.0
        assert play.mark_risk_event("download_url 405", severe=True) == 900.0

        # 熔断期内 _emit_115_url 直接跳过小号、不调用秒传，回退主号出链
        called = []
        play.ensure_play_copy_cid = lambda: called.append(1) or "cid"
        mgr = PlayProxyManager()
        mgr.config = {"url_cache_expire": 1800, "prewarm_next_episode": False}
        out_meta = {}
        u = mgr._emit_115_url(src, [play], {"name": "m.mkv", "pickcode": "pc1", "sha1": "S", "size": 10}, "m.mkv", "Infuse", out_meta)
        mgr.shutdown()
        assert u == "https://cdn/src/pc1"
        assert out_meta["account"] == "主号"
        assert called == []

    def test_soft_timeout_trips_circuit_breaker_after_threshold(self):
        from app.play_proxy import PlayAccount115
        acc = PlayAccount115("小号", {"cookie": "b"})
        # 1 次软超时不立刻熔断，避免偶发抖动误伤
        assert acc.mark_risk_event("timeout", severe=False) == 0.0
        assert not acc.is_risk_cooled_down()
        # 连续 2 次软超时触发 120s 账号级熔断
        assert acc.mark_risk_event("timeout", severe=False) == 120.0
        assert acc.is_risk_cooled_down()

    def test_prewarm_guardrails_respect_cooldown_and_rate_limit(self, tmp_path):
        from app.play_proxy import PlayAccount115, _DirCidStore
        store = _DirCidStore(path=str(tmp_path / "dir_cid.json"))
        store.set("主号", "剧/S1", "s1cid", ttl=3600)
        src = PlayAccount115("主号", {"cookie": "x"}, dir_store=store)
        src.client = mock.Mock(p115_client=object())
        src._dir_videos_cache.set("剧/s1", ["Demo.S01E01.mkv", "Demo.S01E02.mkv", "Demo.S01E03.mkv", "Demo.S01E04.mkv"], 300)

        mgr = PlayProxyManager()
        mgr.config = {"prewarm_next_episode": True, "prewarm_delay_seconds": 0}
        scheduled = []
        mgr._run_async = lambda fn, *a, **k: scheduled.append(a[2])

        # 账号处于风控期 -> 完全禁止预热
        src.mark_risk_event("405", severe=True)
        mgr._schedule_next_episode_prewarm(src, [], "剧/S1/Demo.S01E01.mkv", "Infuse")
        assert scheduled == []

        # 恢复正常后：每分钟最多预热 2 次（第 3 次触发限频被跳过）
        src._risk_cooldown_until = 0.0
        mgr._schedule_next_episode_prewarm(src, [], "剧/S1/Demo.S01E01.mkv", "Infuse")
        mgr._schedule_next_episode_prewarm(src, [], "剧/S1/Demo.S01E02.mkv", "Infuse")
        mgr._schedule_next_episode_prewarm(src, [], "剧/S1/Demo.S01E03.mkv", "Infuse")
        mgr.shutdown()
        assert len(scheduled) == 2

    def test_account_pacing_enforces_min_interval(self, monkeypatch):
        from app.play_proxy import PlayAccount115
        acc = PlayAccount115("主号", {"cookie": "x"})
        monkeypatch.setattr(play_proxy, "_P115_API_MIN_INTERVAL_SECONDS", 0.05)
        t0 = time.monotonic()
        acc._pace_api()
        acc._pace_api()
        elapsed = time.monotonic() - t0
        assert elapsed >= 0.045

    def test_client_burst_detector_warns_once_per_window(self, monkeypatch):
        monkeypatch.setattr(play_proxy, "_CLIENT_BURST_WARN_ITEMS", 3)
        mgr = PlayProxyManager()
        assert mgr._check_client_burst("9.9.9.9", "item1", "emby") is False
        assert mgr._check_client_burst("9.9.9.9", "item2", "emby") is False
        # 第 3 部不同影片触发一次告警
        assert mgr._check_client_burst("9.9.9.9", "item3", "emby") is True
        # 同窗口内第 4 部不重复刷屏告警
        assert mgr._check_client_burst("9.9.9.9", "item4", "emby") is False
        mgr.shutdown()

    def test_clean_play_copies_batches_and_preserves_failed_batches(self, tmp_path, monkeypatch):
        from app.play_proxy import PlayAccount115, PlayCopyRegistry
        monkeypatch.setattr(play_proxy, "_CLEAN_BATCH_SIZE", 2)
        monkeypatch.setattr(play_proxy, "_CLEAN_BATCH_SLEEP_SECONDS", 0.0)
        mgr = PlayProxyManager()
        mgr.registry = PlayCopyRegistry(path=str(tmp_path / "copies.json"))
        for i in range(5):
            mgr.registry.add("小号", f"fid{i}", f"ep{i}.mkv")

        acc = PlayAccount115("小号", {"cookie": "x"})
        batches_seen = []

        class FakeClient:
            def delete_items(self, ids):
                batches_seen.append(list(ids))
                if len(batches_seen) == 2:
                    return {"success": False, "message": "rate limited"}
                return {"success": True}

        acc.client = FakeClient()
        res = mgr.clean_play_copies(acc)
        mgr.shutdown()

        # 第 1 批删 2 个成功，第 2 批失败停止；第 2+3 批共 3 条保留在 registry
        assert res["deleted"] == 2
        assert batches_seen == [["fid0", "fid1"], ["fid2", "fid3"]]
        remaining_ids = [r["file_id"] for r in mgr.registry.all()]
        assert remaining_ids == ["fid2", "fid3", "fid4"]


class TestPlayProxyRemoteRiskControl:
    """方案 C：异地 302 防 115 风控（IP 级缓存隔离、同 IP 粘性/多小号均衡、异地禁回退主号）。"""

    @staticmethod
    def _make_fake_115(name: str, has_file: bool = True, transfer_ok: bool = True):
        from app.play_proxy import PlayAccount115
        acc = PlayAccount115(name, {"cookie": f"ck-{name}"})
        acc.client = mock.Mock(p115_client=object())
        acc.locate_file = lambda rel_path: (
            {"name": rel_path.split("/")[-1], "pickcode": f"pc-{name}-{rel_path}", "sha1": "S1", "size": 100}
            if has_file
            else None
        )
        acc.ensure_play_copy_cid = lambda: f"cid-{name}"
        call_seq = {"n": 0}

        def _dl(pc, user_agent=""):
            call_seq["n"] += 1
            return f"https://cdn.115.example/{name}/{pc}?seq={call_seq['n']}"

        acc.get_download_url = _dl
        acc._dl_seq = call_seq
        acc._transfer_ok = transfer_ok
        return acc

    def test_url_cache_isolated_by_client_ip(self):
        acc = self._make_fake_115("小号1", has_file=True)
        mgr = PlayProxyManager()
        mgr.config = {"url_cache_expire": 1800, "prewarm_next_episode": False}
        mgr._accounts = {"小号1": acc}

        # 北京与广州用同一播放器看同一部片，必须各自拿到独立签名直链
        u_bj_1 = mgr._resolve_115_url(["小号1"], [], "Movies/a.mkv", user_agent="Infuse", out_meta={}, client_ip="203.0.113.10")
        u_gz_1 = mgr._resolve_115_url(["小号1"], [], "Movies/a.mkv", user_agent="Infuse", out_meta={}, client_ip="198.51.100.20")
        # 北京快进重连仍命中自己的缓存
        u_bj_2 = mgr._resolve_115_url(["小号1"], [], "Movies/a.mkv", user_agent="Infuse", out_meta={}, client_ip="203.0.113.10")
        mgr.shutdown()

        assert u_bj_1 != u_gz_1
        assert u_bj_1 == u_bj_2
        assert acc._dl_seq["n"] == 2

    def test_singleflight_does_not_coalesce_different_remote_ips(self):
        import threading as _threading
        mgr = PlayProxyManager()
        seen_ips = []
        lock = _threading.Lock()

        def slow_resolve(server_conf, item_id, user_agent="", meta=None, media_source_id="", client_ip=""):
            with lock:
                seen_ips.append(client_ip)
            time.sleep(0.1)
            return f"https://cdn.example/{client_ip}"

        mgr._resolve_play_url_uncached_flight = slow_resolve
        results = {}
        barrier = _threading.Barrier(2)

        def worker(ip):
            barrier.wait()
            results[ip] = mgr.resolve_play_url(
                {"host": "http://emby:8096", "api_key": "k"}, "1001",
                user_agent="Infuse", client_ip=ip,
            )

        t1 = _threading.Thread(target=worker, args=("203.0.113.10",))
        t2 = _threading.Thread(target=worker, args=("198.51.100.20",))
        t1.start(); t2.start()
        t1.join(timeout=5); t2.join(timeout=5)
        mgr.shutdown()

        assert sorted(seen_ips) == ["198.51.100.20", "203.0.113.10"]
        assert results["203.0.113.10"] == "https://cdn.example/203.0.113.10"
        assert results["198.51.100.20"] == "https://cdn.example/198.51.100.20"

    def test_remote_blocks_primary_fallback_while_local_and_whitelist_allowed(self):
        sub1 = self._make_fake_115("小号1", has_file=False)
        primary = self._make_fake_115("主号", has_file=True)
        mgr = PlayProxyManager()
        mgr.config = {
            "url_cache_expire": 1800,
            "prewarm_next_episode": False,
            "remote_block_primary_fallback": True,
            "remote_local_cidrs": "100.64.0.0/10",
        }
        mgr._accounts = {"小号1": sub1, "主号": primary}
        # 模拟小号1秒传失败
        mgr._second_transfer_with_timeout = lambda play, src, meta, cid: None

        # 1) 异地公网 IP：小号1失败，严禁回退主号
        meta_remote = {}
        u_remote = mgr._resolve_115_url(
            ["小号1", "主号"], [], "Movies/a.mkv", user_agent="Infuse",
            out_meta=meta_remote, thresholds=[5, None], client_ip="203.0.113.10",
        )
        assert u_remote is None
        assert meta_remote.get("remote_blocked") is True

        # 2) 局域网内网 IP：允许回退主号 302
        meta_lan = {}
        u_lan = mgr._resolve_115_url(
            ["小号1", "主号"], [], "Movies/a.mkv", user_agent="Infuse",
            out_meta=meta_lan, thresholds=[5, None], client_ip="192.168.1.88",
        )
        assert u_lan and "/主号/" in u_lan
        assert meta_lan.get("account") == "主号"

        # 3) Tailscale 白名单网段 IP：同样视为本地，允许回退主号
        meta_wl = {}
        u_wl = mgr._resolve_115_url(
            ["小号1", "主号"], [], "Movies/a.mkv", user_agent="Infuse",
            out_meta=meta_wl, thresholds=[5, None], client_ip="100.64.1.25",
        )
        assert u_wl and "/主号/" in u_wl

        # 4) 关闭开关后：异地也允许回退主号
        mgr.config["remote_block_primary_fallback"] = False
        meta_allow = {}
        u_allow = mgr._resolve_115_url(
            ["小号1", "主号"], [], "Movies/a.mkv", user_agent="Infuse",
            out_meta=meta_allow, thresholds=[5, None], client_ip="203.0.113.10",
        )
        mgr.shutdown()
        assert u_allow and "/主号/" in u_allow

    def test_multi_subaccount_ip_stickiness_balancing_and_cap(self):
        sub1 = self._make_fake_115("小号1", has_file=True)
        sub2 = self._make_fake_115("小号2", has_file=True)
        primary = self._make_fake_115("主号", has_file=True)
        mgr = PlayProxyManager()
        mgr.config = {
            "url_cache_expire": 1800,
            "prewarm_next_episode": False,
            "remote_block_primary_fallback": True,
            "remote_max_ips_per_account": 1,
        }
        mgr._accounts = {"小号1": sub1, "小号2": sub2, "主号": primary}

        # 1) 北京首播 -> 按原优先级落到小号1
        m_bj1 = {}
        u_bj1 = mgr._resolve_115_url(
            ["小号1", "小号2", "主号"], [], "TV/ep1.mkv", user_agent="Infuse",
            out_meta=m_bj1, thresholds=[5, 5, None], client_ip="203.0.113.10",
        )
        assert u_bj1 and m_bj1["account"] == "小号1"
        mgr.register_active_play("dev-bj-1", "ep1", "小号1", "e1", client_ip="203.0.113.10")

        # 2) 北京同 IP 追第 2 集 / 开第 2 台设备 -> 粘在小号1，不算新增异地 IP
        m_bj2 = {}
        u_bj2 = mgr._resolve_115_url(
            ["小号1", "小号2", "主号"], [], "TV/ep2.mkv", user_agent="Infuse",
            out_meta=m_bj2, thresholds=[5, 5, None], client_ip="203.0.113.10",
        )
        assert u_bj2 and m_bj2["account"] == "小号1"

        # 3) 广州上线 -> 小号1 已有 1 个异地 IP，自动均衡分去空闲的小号2
        m_gz = {}
        u_gz = mgr._resolve_115_url(
            ["小号1", "小号2", "主号"], [], "TV/ep1.mkv", user_agent="Infuse",
            out_meta=m_gz, thresholds=[5, 5, None], client_ip="198.51.100.20",
        )
        assert u_gz and m_gz["account"] == "小号2"
        mgr.register_active_play("dev-gz-1", "ep1", "小号2", "e1", client_ip="198.51.100.20")

        # 4) 上海（第 3 个外地 IP）上线 -> 两小号均达 max_ips=1，拦截不回退主号
        m_sh = {}
        u_sh = mgr._resolve_115_url(
            ["小号1", "小号2", "主号"], [], "TV/ep3.mkv", user_agent="Infuse",
            out_meta=m_sh, thresholds=[5, 5, None], client_ip="198.51.100.99",
        )
        assert u_sh is None
        assert m_sh.get("remote_blocked") is True

        # 5) 放开 max_ips 且小号1 触发 405 冷却 -> 北京自动故障转移到健康的小号2（仍不碰主号）
        mgr.config["remote_max_ips_per_account"] = 0
        sub1.mark_risk_event("405", severe=True)
        m_bj_failover = {}
        u_bj_fo = mgr._resolve_115_url(
            ["小号1", "小号2", "主号"], [], "TV/ep3.mkv", user_agent="Infuse",
            out_meta=m_bj_failover, thresholds=[5, 5, None], client_ip="203.0.113.10",
        )
        mgr.shutdown()
        assert u_bj_fo and m_bj_failover["account"] == "小号2"

    def test_handle_emby_request_returns_503_when_remote_primary_blocked(self):
        mgr = PlayProxyManager()
        mgr.config = {"enabled": True, "remote_block_primary_fallback": True}

        def fake_resolve(server_conf, item_id, user_agent="", meta=None, media_source_id="", client_ip=""):
            if meta is not None:
                meta["remote_blocked"] = True
            return None

        mgr.resolve_play_url = fake_resolve
        res = play_proxy.handle_emby_request(
            mgr,
            {"name": "e1", "host": "http://emby:8096", "api_key": "k", "switch": True},
            "GET",
            "/emby/videos/12345/stream.mkv?Static=true",
            {"User-Agent": "Infuse"},
            client_ip="203.0.113.10",
        )
        mgr.shutdown()
        assert res["type"] == "error"
        assert res["status"] == 503

    def test_cross_transfer_mode_blocks_remote_primary_fallback(self):
        src = self._make_fake_115("主号", has_file=True)
        sub1 = self._make_fake_115("小号1", has_file=False)
        sub1.mark_risk_event("405", severe=True)

        mgr = PlayProxyManager()
        mgr.config = {
            "url_cache_expire": 1800,
            "prewarm_next_episode": False,
            "remote_block_primary_fallback": True,
        }
        mgr._accounts = {"主号": src, "小号1": sub1}
        meta = {}
        u = mgr._resolve_115_url(
            ["主号"], ["小号1"], "Movies/a.mkv", user_agent="Infuse",
            out_meta=meta, client_ip="203.0.113.10",
        )
        mgr.shutdown()
        assert u is None
        assert meta.get("remote_blocked") is True


def test_http_server_backlog_and_keepalive_protocol():
    assert play_proxy._PlayProxyHTTPServer.request_queue_size >= 128
    assert play_proxy._PlayProxyHTTPServer.allow_reuse_address is True
    assert play_proxy._PlayProxyHTTPServer.daemon_threads is True


def test_emby_image_cache_control_headers():
    # Tagged Emby poster -> 7-day immutable strong cache
    hdrs = play_proxy._apply_emby_image_cache_headers(
        "GET", "/emby/Items/924530/Images/Primary?maxWidth=300&tag=abc123", 200,
        [("Content-Type", "image/jpeg"), ("Cache-Control", "public")],
    )
    assert dict(hdrs)["Cache-Control"] == "public, max-age=604800, immutable"

    # Untagged Emby poster -> 1-hour cache
    hdrs2 = play_proxy._apply_emby_image_cache_headers(
        "GET", "/emby/Items/924530/Images/Primary?maxWidth=300", 200,
        [("Content-Type", "image/jpeg"), ("Cache-Control", "public")],
    )
    assert dict(hdrs2)["Cache-Control"] == "public, max-age=3600"

    # Non-image Emby API -> untouched
    hdrs3 = play_proxy._apply_emby_image_cache_headers(
        "GET", "/emby/Items?Limit=20&tag=abc", 200,
        [("Content-Type", "application/json"), ("Cache-Control", "public")],
    )
    assert dict(hdrs3)["Cache-Control"] == "public"

    # Explicit upstream max-age / no-cache -> respected
    hdrs4 = play_proxy._apply_emby_image_cache_headers(
        "GET", "/emby/Items/924530/Images/Primary?tag=abc", 200,
        [("Cache-Control", "no-cache")],
    )
    assert dict(hdrs4)["Cache-Control"] == "no-cache"


def test_proxy_forwards_options_and_patch_without_play_intercept():
    import http.client
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    seen = []

    class UpstreamHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            pass

        def do_OPTIONS(self):
            seen.append(("OPTIONS", self.path, self.headers.get("Origin"), b""))
            self.send_response(200)
            self.send_header("Access-Control-Allow-Origin", self.headers.get("Origin") or "*")
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_PATCH(self):
            length = int(self.headers.get("Content-Length") or "0")
            body = self.rfile.read(length) if length else b""
            seen.append(("PATCH", self.path, self.headers.get("Origin"), body))
            payload = b"patched"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    upstream = ThreadingHTTPServer(("127.0.0.1", 0), UpstreamHandler)
    up_port = upstream.server_address[1]
    t_up = threading.Thread(target=upstream.serve_forever, daemon=True)
    t_up.start()

    class _FailIfCalledManager:
        def resolve_play_url(self, *args, **kwargs):
            raise AssertionError("OPTIONS must not trigger resolve_play_url")

    handler_cls = type(
        "_TestProxyHandler",
        (play_proxy._EmbyProxyRequestHandler,),
        {
            "proxy_manager": _FailIfCalledManager(),
            "server_conf": {"name": "test", "host": f"http://127.0.0.1:{up_port}", "switch": True},
        },
    )
    proxy = play_proxy._PlayProxyHTTPServer(("127.0.0.1", 0), handler_cls)
    px_port = proxy.server_address[1]
    t_px = threading.Thread(target=proxy.serve_forever, daemon=True)
    t_px.start()

    try:
        conn = http.client.HTTPConnection("127.0.0.1", px_port, timeout=5)
        conn.request("OPTIONS", "/emby/system/info/public", headers={"Origin": "app://emby"})
        resp = conn.getresponse()
        body = resp.read()
        assert resp.status == 200
        assert resp.getheader("Access-Control-Allow-Origin") == "app://emby"
        assert body == b""

        conn.request("OPTIONS", "/Videos/12345/stream.mkv", headers={"Origin": "app://emby"})
        resp2 = conn.getresponse()
        assert resp2.status == 200
        assert resp2.read() == b""

        conn.request("PATCH", "/emby/Items/1", body=b'{"ok":true}', headers={"Content-Type": "application/json"})
        resp3 = conn.getresponse()
        assert resp3.status == 200
        assert resp3.read() == b"patched"
        conn.close()

        assert seen == [
            ("OPTIONS", "/emby/system/info/public", "app://emby", b""),
            ("OPTIONS", "/Videos/12345/stream.mkv", "app://emby", b""),
            ("PATCH", "/emby/Items/1", None, b'{"ok":true}'),
        ]
    finally:
        proxy.shutdown()
        proxy.server_close()
        upstream.shutdown()
        upstream.server_close()


def test_match_blocked_client_rules():
    from app import play_proxy as pp

    assert pp._match_blocked_client("", "/emby/System/Info", {"User-Agent": "Hills Windows/1.8.0"}) == ""
    assert (
        pp._match_blocked_client(
            "Hills",
            "/emby/videos/123/stream.mkv",
            {"User-Agent": "Hills Windows/1.8.0 (windows; 26100.ge_release.240331-1435)"},
        )
        == "hills"
    )
    assert pp._match_blocked_client("Hills，Infuse", "/System/Info", {"User-Agent": "Infuse/8.0"}) == "infuse"
    assert pp._match_blocked_client("Hills", "/System/Info", {"X-Emby-Client": "Hills Android"}) == "hills"
    assert (
        pp._match_blocked_client(
            "Hills",
            "/System/Info",
            {"X-Emby-Authorization": 'MediaBrowser Client="Hills Windows", Device="PC"'},
        )
        == "hills"
    )
    assert pp._match_blocked_client("Hills", "/System/Info?X-Emby-Client=Hills", {}) == "hills"
    # 不误伤其他客户端、子串词或 Device 名
    assert pp._match_blocked_client("Hills", "/System/Info", {"User-Agent": "SenPlayer/6.4.3"}) == ""
    assert pp._match_blocked_client("Hills", "/System/Info", {"User-Agent": "VidHub/3.1.5"}) == ""
    assert pp._match_blocked_client("Hills", "/System/Info", {"User-Agent": "libmpv"}) == ""
    assert pp._match_blocked_client("Hills", "/System/Info", {"User-Agent": "chills/1.0"}) == ""
    assert (
        pp._match_blocked_client(
            "Hills",
            "/System/Info",
            {"X-Emby-Authorization": 'MediaBrowser Client="SenPlayer", Device="Hills PC"'},
        )
        == ""
    )


def test_handle_emby_request_blocks_client_for_all_paths():
    from app import play_proxy as pp

    calls = []

    class FakeMgr:
        config = {"blocked_clients": "Hills"}

        def resolve_play_url(self, *args, **kwargs):
            calls.append(("resolve", args))
            return "https://cdn.example.com/file.mkv"

        def _run_async(self, fn, *args, **kwargs):
            calls.append(("async", args))

        def register_active_play(self, *args, **kwargs):
            calls.append(("active", args))

        def _check_client_burst(self, *args, **kwargs):
            pass

    server_conf = {"name": "emby1", "host": "http://127.0.0.1:8096", "switch": True}
    # 1) 非播放连接请求：直接 403，不反代上游
    res_info = pp.handle_emby_request(
        FakeMgr(),
        server_conf,
        "GET",
        "/emby/Users/u1/Items",
        {"User-Agent": "Hills Windows/1.8.0 (windows; 26100.ge_release.240331-1435)"},
        client_ip="203.0.113.8",
    )
    assert res_info["type"] == "error"
    assert res_info["status"] == 403
    assert "hills" in res_info["message"]
    assert calls == []

    # 2) 播放请求：直接 403，不解析直链，并异步记客户端拦截
    res_play = pp.handle_emby_request(
        FakeMgr(),
        server_conf,
        "GET",
        "/emby/videos/999/stream.mkv",
        {"X-Emby-Authorization": 'MediaBrowser Client="Hills", Device="Win"'},
        client_ip="203.0.113.8",
    )
    assert res_play["type"] == "error"
    assert res_play["status"] == 403
    assert [c for c in calls if c[0] == "resolve"] == []
    assert any(c[0] == "async" and c[1][0] == "客户端拦截" for c in calls)

    # 3) 正常客户端放行进入播放解析
    res_ok = pp.handle_emby_request(
        FakeMgr(),
        server_conf,
        "GET",
        "/emby/videos/999/stream.mkv",
        {"User-Agent": "SenPlayer/6.4.3"},
        client_ip="203.0.113.8",
    )
    assert res_ok["type"] == "redirect"


def test_dashboard_summary_counts_client_blocked(tmp_path, monkeypatch):
    import time
    from app import play_proxy as pp

    monkeypatch.setattr(pp, "PLAY_ACCESS_FILE", str(tmp_path / "access.json"))
    monkeypatch.setattr(pp, "ACTIVE_PLAYS_FILE", str(tmp_path / "active.json"))
    monkeypatch.setattr(pp, "PLAY_COPIES_FILE", str(tmp_path / "copies.json"))
    mgr = pp.PlayProxyManager()
    mgr.config = {"enabled": True, "emby_servers": [], "accounts_115": [], "accounts_123": [], "accounts_guangya": []}
    now = time.time()
    mgr.access_log._records = [
        {"ts": now, "entry": "e1", "user": "u", "ua": "Hills Windows/1.8.0", "ip": "1.2.3.4", "item_id": "1", "item_name": "A", "action": "客户端拦截", "account": "禁用:hills", "count": 3},
        {"ts": now, "entry": "e1", "user": "u", "ua": "Infuse", "ip": "1.2.3.4", "item_id": "2", "item_name": "B", "action": "异地拦截", "account": "", "count": 2},
    ]
    summary = mgr.dashboard_summary()
    assert summary["blocked_24h"] == 5
