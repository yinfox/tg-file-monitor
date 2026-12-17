"""MP 推荐榜未给 TMDB ID 时，同名老片不能触发电影订阅或清理。"""
import datetime
import json
import sys
import time
from unittest.mock import Mock

import pytest

from scripts import update_drama_calendar_env as env


TITLE = "红衣新娘"
OLD = {"id": 112885, "title": TITLE, "release_date": "1937-10-08"}
OTHER = {"id": 778999, "title": TITLE, "release_date": "2022-08-04"}
NEW = {"id": 999999, "title": TITLE, "release_date": "2026-12-07"}


def response(data):
    return Mock(status_code=200, content=b"x", json=Mock(return_value=data))


@pytest.mark.parametrize("year, tolerance, expected", [
    (2026, 2, None), (2024, 2, OTHER["id"]), (2023, 0, None), (None, 2, OLD["id"]),
])
def test_year_filter_before_scoring(monkeypatch, year, tolerance, expected):
    # 热度和地区加分不能让超容差的同名片挤掉可靠候选。
    results = [dict(OLD, popularity=100, origin_country=["CN"]), OTHER]
    monkeypatch.setattr(env, "_tmdb_request_get", lambda *a, **kw: response({"results": results}))
    monkeypatch.setattr(env, "_tmdb_enrich_fields", lambda *a: {})
    identity, _ = env._resolve_tmdb_movie_identity_for_sync(
        TITLE, api_key="k", language="zh-CN", region="CN", timeout=5,
        year_tolerance=tolerance, min_confidence_score=70, reference_year=year)
    assert (identity or {}).get("tmdbid") == expected


@pytest.mark.parametrize("release, seeded", [("12.07", True), ("", True), ("12.07", False)])
def test_ranking_reconciliation(tmp_path, monkeypatch, release, seeded):
    """旧版错误身份及无年份首映缓存都存在时，多轮调度应保持待确认，后续自动恢复。"""
    class Today(datetime.date):
        @classmethod
        def today(cls):
            return cls(2026, 12, 17)

    monkeypatch.setattr(datetime, "date", Today)
    library = tmp_path / "drama_library.json"
    cache = tmp_path / "drama_library_tmdb_cache.json"
    dates = tmp_path / "tmdb_tv_status_cache.json"
    key = f"movie|{TITLE}|2026"
    old = {"tmdbid": OLD["id"], "name": TITLE, "year": "1937", "type": "电影"}
    if seeded:
        cache.write_text(json.dumps({key: {"resolved": old, "reason": "exact_title+year_far", "ts": time.time()}}))
    dates.write_text(json.dumps({"items": {f"movie|zh-CN|CN|0|{TITLE}": {
        "release_date": OLD["release_date"], "ts": time.time()}}}))
    if seeded:
        env.drama_library.save_library({"items": [{
            "title": TITLE, "tmdbid": OLD["id"], "year": "1937", "category": "movie",
            "media_type": "movie", "sources": ["mp_ranking_movie"], "status": "ongoing",
            "first_air_date": NEW["release_date"] if release else "",
        }]}, str(library))
    ranking = [{"title": TITLE, "year": "2026", "type": "电影", "release_date": release}]
    candidates = [OLD, OTHER, {"id": 1575132, "title": "红嫁衣：纸新娘", "release_date": "2025-10-31"}]
    subscriptions = [dict(old, id=2)] if seeded else []
    writes = []

    def get(url, **kwargs):
        if "/recommend/" in url:
            return response(ranking if url.endswith("/douban_showing") else [])
        if url.endswith("/subscribe/list"):
            return response(subscriptions)
        if "/subscribe/history/" in url:
            return response([])
        if url.endswith("/search/movie"):
            return response({"results": candidates})
        if url.endswith("/search/tv"):
            return response({"results": []})
        for movie in candidates:
            if url.endswith(f"/movie/{movie['id']}"):
                return response(movie)
        pytest.fail(url)

    def post(url, **kwargs):
        assert url.endswith("/subscribe/")
        body = kwargs["json"]
        writes.append(("POST", body["tmdbid"]))
        subscriptions.append(dict(body, id=1))
        return response({"success": True})

    def delete(url, **kwargs):
        writes.append(("DELETE", url))
        subscriptions.clear()
        return response({"success": True})

    monkeypatch.setattr(env.requests, "get", get)
    monkeypatch.setattr(env.requests, "post", post)
    monkeypatch.setattr(env.requests, "delete", delete)
    monkeypatch.setattr(env, "_sync_emby_inventory", lambda *a: ("u", [{"Type": "Movie", "Name": "其他电影"}]))
    monkeypatch.setattr(sys, "argv", [
        "calendar", "--source", "mp_ranking", "--append", "--no-short-drama-online-verify",
        "--drama-library-file", str(library), "--tmdb-cache-file", str(dates),
        "--state-file", str(tmp_path / "state.json"), "--tmdb-api-key", "k",
        "--moviepilot-sync", "--moviepilot-url", "http://mp", "--moviepilot-token", "t",
    ])
    if not seeded:
        # 显式配置 0 时，2025 年的同名片也不能通过。
        sys.argv.extend(["--tmdb-year-tolerance", "0"])
        candidates.append(dict(OLD, id=123, release_date="2025-10-08"))
    for _ in range(4):
        assert env.main() == 0
    assert writes == []
    item, = env.drama_library.load_library(str(library))["items"]
    assert item["status"] == "pending" and not item["tmdbid"]
    assert env._collect_library_tmdbid_hints(str(library))[TITLE]["year"] == "2026"

    # 榜单临时不可用，库存复检不能按裸片名清理，也不能退回无年份搜索。
    entry = ranking.pop()
    assert env.main() == 1  # 唯一来源无数据，脚本不写入名单
    assert env.drama_library.load_library(str(library))["items"][0]["status"] == "pending"
    assert not writes
    # 榜单恢复但本片下榜，不能连带退订已有的 1937 年同名电影。
    if not release:
        ranking.append({"title": "另一部电影", "year": "2026", "type": "电影"})
        assert env.main() == 0
        assert TITLE not in env._collect_library_titles(str(library))
        assert not writes
    ranking[:] = [entry]

    # 模拟 24 小时失败缓存过期，TMDB 已收录正确版本。
    identities = json.loads(cache.read_text())
    assert not identities[key]["resolved"]
    identities[key]["ts"] -= 25 * 3600
    cache.write_text(json.dumps(identities))
    candidates.append(NEW)
    for _ in range(3):
        assert env.main() == 0
    assert writes == [("POST", NEW["id"])]
    item, = env.drama_library.load_library(str(library))["items"]
    assert item["status"] == "ongoing" and item["tmdbid"] == NEW["id"]


@pytest.mark.parametrize("hint_id", [0, 42])
def test_long_running_tv_still_subscribes_missing_season(monkeypatch, hint_id):
    """榜单年份对应第 13 季，TMDB 剧集年份对应第 1 季，有无 ID 均只补缺季。"""
    title = "跨年剧集"
    series = {"id": 42, "name": title, "first_air_date": "2014-01-01",
              "seasons": [{"season_number": n, "episode_count": 1} for n in range(1, 14)]}
    inventory = [{"Id": "show", "Type": "Series", "Name": title, "ProductionYear": 2014,
                  "ProviderIds": {"Tmdb": "42"}}]
    episodes = [{"Id": str(n), "ParentIndexNumber": n, "IndexNumber": 1} for n in range(1, 13)]

    def get(url, **kwargs):
        if "/subscribe/" in url:
            return response([])
        if url.endswith("/search/tv"):
            assert not hint_id
            return response({"results": [series]})
        if url.endswith("/tv/42"):
            return response(series)
        if url.endswith("/Shows/show/Episodes"):
            return response({"Items": episodes, "TotalRecordCount": len(episodes)})
        pytest.fail(url)

    monkeypatch.setattr(env, "_sync_emby_inventory", lambda *a: ("u", inventory))
    monkeypatch.setattr(env.requests, "get", get)
    post = Mock(return_value=response({"success": True}))
    monkeypatch.setattr(env.requests, "post", post)
    result = env._sync_moviepilot_subscriptions(
        [title], enabled=True, all_seasons=True, base_url="http://mp", api_token="t",
        tmdb_api_key="k", emby_base_url="http://emby", emby_api_key="e",
        tmdbid_hints={title: {"tmdbid": hint_id, "media_type": "电视剧", "year": "2026"}})
    assert result["library_complete"] == 12
    post.assert_called_once()
    assert post.call_args.kwargs["json"] == {
        "type": "电视剧", "tmdbid": 42, "name": title, "year": "2014", "season": 13,
    }
