"""Emby 入库比对路径白名单（path_prefixes）过滤测试。"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app import drama_subscriptions


def test_path_allowed_no_prefixes_passes_everything():
    assert drama_subscriptions._emby_path_allowed({"Path": "/CloudNAS/guangya/a.mkv"}, [])
    assert drama_subscriptions._emby_path_allowed({}, [])


def test_path_allowed_filters_by_prefix():
    prefixes = ["/CloudNAS/115open/"]
    assert drama_subscriptions._emby_path_allowed({"Path": "/CloudNAS/115open/tv/a/S01E01.mkv"}, prefixes)
    assert not drama_subscriptions._emby_path_allowed({"Path": "/CloudNAS/guangya/tv/a/S01E01.mkv"}, prefixes)
    # Path 缺失保守保留，避免误判缺失触发重复下载
    assert drama_subscriptions._emby_path_allowed({"Path": ""}, prefixes)
    assert drama_subscriptions._emby_path_allowed({}, prefixes)


def test_path_allowed_multiple_prefixes():
    prefixes = ["/CloudNAS/115open/", "/mnt/115/"]
    assert drama_subscriptions._emby_path_allowed({"Path": "/mnt/115/x.mkv"}, prefixes)


def test_parse_prefixes_accepts_fullwidth_comma():
    """全角逗号/分号分隔也要能拆成多条前缀（用户中文输入习惯）。"""
    import app.app as app_mod

    parsed = app_mod._parse_emby_library_ids("/media/电影，/media/电视剧")
    assert parsed == ["/media/电影", "/media/电视剧"]
    parsed2 = app_mod._parse_emby_library_ids("/a;/b；/c,/d")
    assert parsed2 == ["/a", "/b", "/c", "/d"]


def test_path_allowed_falls_back_to_last_segment():
    """Emby 容器挂载根与本机填写根不同：按前缀最后一段目录名整段匹配。"""
    prefixes = ["/CloudNAS/115open"]
    # Emby 里实际是 /media/115open/...，最后一段 115open 整段命中
    assert drama_subscriptions._emby_path_allowed({"Path": "/media/115open/tv/a/S01E01.mkv"}, prefixes)
    # 其它盘不命中
    assert not drama_subscriptions._emby_path_allowed({"Path": "/media/guangya/tv/a/S01E01.mkv"}, prefixes)
    # 同名子串不算整段：115open-backup 不能命中 115open
    assert not drama_subscriptions._emby_path_allowed({"Path": "/media/115open-backup/x.mkv"}, prefixes)


def test_path_allowed_generic_cjk_segment_never_falls_back():
    """纯中文通用库名（电影/电视剧）在每个网盘下都有同名目录，整段兜底会把
    其它盘的文件误判成已入库（警之光 S04 被光鸭 strm 凑满即由此引发），
    这类前缀只走严格前缀匹配。"""
    prefixes = ["/media/电影", "/media/电视剧"]
    assert drama_subscriptions._emby_path_allowed({"Path": "/media/电视剧/欧美剧/a/S01E01.strm"}, prefixes)
    assert not drama_subscriptions._emby_path_allowed({"Path": "/media/光鸭/电视剧/欧美剧/a/S01E01.strm"}, prefixes)
    assert not drama_subscriptions._emby_path_allowed({"Path": "/media/123云盘/电影/b.mkv"}, prefixes)
    # 含数字的网盘目录名（123云盘/115open）仍可享受整段兜底
    prefixes2 = ["/CloudNAS/123云盘"]
    assert drama_subscriptions._emby_path_allowed({"Path": "/media/123云盘/电影/b.mkv"}, prefixes2)


def test_build_tv_status_filters_episodes_by_path(monkeypatch):
    episodes = [
        {"IndexNumber": 1, "ParentIndexNumber": 1, "Path": "/CloudNAS/115open/tv/a/S01E01.mkv"},
        {"IndexNumber": 2, "ParentIndexNumber": 1, "Path": "/CloudNAS/guangya/tv/a/S01E02.mkv"},
        {"IndexNumber": 3, "ParentIndexNumber": 1, "Path": "/CloudNAS/115open/tv/a/S01E03.mkv"},
    ]
    monkeypatch.setattr(drama_subscriptions, "_emby_fetch_all", lambda *a, **k: episodes)
    item = {"media_type": "tv", "tmdb_id": 1, "season": 1, "title": "A", "total_episode": 3}
    status = drama_subscriptions._build_tv_status(
        None, "http://emby", "key", "u1", item, "tv", [{"Id": "s1"}],
        path_prefixes=["/CloudNAS/115open/"],
    )
    assert status["count"] == 2
    assert status["state"] == "partial"


def test_build_tv_status_no_prefix_counts_all(monkeypatch):
    episodes = [
        {"IndexNumber": 1, "ParentIndexNumber": 1, "Path": "/CloudNAS/115open/tv/a/S01E01.mkv"},
        {"IndexNumber": 2, "ParentIndexNumber": 1, "Path": "/CloudNAS/guangya/tv/a/S01E02.mkv"},
    ]
    monkeypatch.setattr(drama_subscriptions, "_emby_fetch_all", lambda *a, **k: episodes)
    item = {"media_type": "tv", "tmdb_id": 1, "season": 1, "title": "A", "total_episode": 2}
    status = drama_subscriptions._build_tv_status(
        None, "http://emby", "key", "u1", item, "tv", [{"Id": "s1"}],
    )
    assert status["count"] == 2
    assert status["state"] == "complete"


def test_app_level_filter_helpers():
    from app.app import _parse_emby_path_prefixes, _emby_filter_items_by_path_prefixes

    prefixes = _parse_emby_path_prefixes("/CloudNAS/115open/, /mnt/115/\n")
    assert prefixes == ["/CloudNAS/115open/", "/mnt/115/"]
    items = [
        {"Path": "/CloudNAS/115open/a.mkv"},
        {"Path": "/CloudNAS/guangya/b.mkv"},
        {"Name": "no-path"},
    ]
    kept = _emby_filter_items_by_path_prefixes(items, prefixes)
    assert len(kept) == 2
    assert kept[0]["Path"].endswith("a.mkv")
    # 未配置白名单时原样返回
    assert len(_emby_filter_items_by_path_prefixes(items, [])) == 3


def test_path_prefixes_omit_user_id_to_avoid_emby_multiversion_collapse():
    """启用路径白名单时，查 Emby 清单与分集不得带 UserId，防止 Emby 折叠 115+光鸭多版本导致 115 副本丢失。"""
    calls = []

    def fake_request_json(base_url, api_key, path, params=None, timeout=15):
        calls.append((path, dict(params or {})))
        if path.endswith("/Items"):
            return True, {"Items": [{"Id": "s1", "Type": "Series", "Name": "艾米丽在巴黎", "ProviderIds": {"Tmdb": "82596"}}]}, ""
        if path == "/Shows/s1/Episodes":
            # 模拟 Emby：若带 UserId 则只返回光鸭主版本；不带 UserId 才返回双盘全部条目
            if (params or {}).get("UserId"):
                return True, {"Items": [
                    {"ParentIndexNumber": 3, "IndexNumber": 1, "Path": "/media/光鸭/S03E01.strm",
                     "MediaSources": [{"Path": "/CloudNAS/光鸭云盘/S03E01.mkv"}]},
                ]}, ""
            return True, {"Items": [
                {"ParentIndexNumber": 3, "IndexNumber": 1, "Path": "/media/光鸭/S03E01.strm",
                 "MediaSources": [{"Path": "/CloudNAS/光鸭云盘/S03E01.mkv"}]},
                {"ParentIndexNumber": 3, "IndexNumber": 1, "Path": "/media/电视剧/S03E01.strm",
                 "MediaSources": [{"Path": "/CloudNAS/115open/S03E01.mkv"}]},
            ]}, ""
        return True, {"Items": []}, ""

    item = {"media_type": "tv", "tmdb_id": 82596, "season": 3, "title": "艾米丽在巴黎", "total_episode": 1}
    st = drama_subscriptions.emby_library_status(
        fake_request_json, "http://emby", "k", "uid-1", item, path_prefixes=["/CloudNAS/115open/"]
    )
    assert st["state"] == "complete"
    assert st["count"] == 1
    assert calls[0][0] == "/Items"
    ep_calls = [c for c in calls if c[0] == "/Shows/s1/Episodes"]
    assert ep_calls and "UserId" not in ep_calls[0][1]


def test_sync_emby_inventory_and_episodes_omit_user_id_with_path_prefixes():
    """追剧日历 MP 同步在启用 path_prefixes 时应查全局 /Items 且分集不传 UserId。"""
    import scripts.update_drama_calendar_env as drama_env
    from unittest import mock

    seen = []

    def fake_items(base, key, path, params):
        seen.append((path, dict(params)))
        if path == "/Items":
            return [{"Id": "s1", "Type": "Series", "Name": "艾米丽在巴黎", "ProviderIds": {"Tmdb": "82596"}}]
        return []

    with mock.patch.object(drama_env, "_sync_emby_items", side_effect=fake_items):
        uid, inv = drama_env._sync_emby_inventory(
            "http://emby", "k", "60b421357d4d40e59bd2474da8945334", "", include_all_versions=True
        )
    assert uid == "60b421357d4d40e59bd2474da8945334"
    assert len(inv) == 1
    assert seen[0][0] == "/Items"
