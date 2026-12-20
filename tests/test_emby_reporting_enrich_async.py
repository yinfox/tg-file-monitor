"""播放统计媒体榜补齐：页面渲染不搜 Emby，只用本地映射缓存 + 后台单线程补齐。"""
import json
import time
from unittest.mock import patch

import app.app as app_module
from app.services import emby_manage_service as svc


def _reset_enrich_state():
    with svc._EMBY_REPORTING_ENRICH_LOCK:
        svc._EMBY_REPORTING_ENRICH_PENDING.clear()
        svc._EMBY_REPORTING_ENRICH_THREAD = None


def _fake_reports(path, params):
    if path == "/user_usage_stats/MoviesReport":
        return [{"label": "示例电影", "count": 3, "time": 3600}]
    if path == "/user_usage_stats/TvShowsReport":
        return [{"label": "示例剧集", "count": 2, "time": 1800}]
    return []


def test_build_stats_never_searches_emby_synchronously(tmp_path):
    calls = []
    scheduled = []

    def fake_request(base_url, api_key, path, *, params=None, **kwargs):
        calls.append((path, dict(params or {})))
        return (True, _fake_reports(path, params), "")

    with patch.object(app_module, "CONFIG_DIR", str(tmp_path)), \
         patch.object(app_module, "_emby_ttl_cache_get", return_value=None), \
         patch.object(app_module, "_emby_ttl_cache_set"), \
         patch.object(app_module, "_emby_request_json_cached", side_effect=fake_request), \
         patch.object(svc, "_emby_reporting_schedule_media_enrich",
                      side_effect=lambda b, k, u, rows: scheduled.append(rows) or len(rows)):
        stats = svc._build_emby_reporting_stats("http://emby", "key", days=30, user_id="u1")

    assert stats["available"] is True
    assert not any("SearchTerm" in params for _, params in calls)
    assert all("Items" not in path for path, _ in calls)
    assert len(scheduled) == 1
    assert len(scheduled[0]) == 2
    assert all(not row.get("item_id") for row in stats["media_top"])


def test_cache_hit_returns_without_any_emby_request(tmp_path):
    cached = {
        "available": True,
        "days": 30,
        "summary": {"play_count": 1},
        "trend": [],
        "count_axis": ["5", "0"],
        "time_axis": ["5", "0"],
        "user_top": [],
        "media_top": [{"label": "示例电影", "kind": "电影", "count": 1, "item_id": ""}],
        "error": "",
    }
    with patch.object(app_module, "CONFIG_DIR", str(tmp_path)), \
         patch.object(app_module, "_emby_ttl_cache_get", return_value=cached), \
         patch.object(app_module, "_emby_request_json_cached", side_effect=AssertionError("不应请求 Emby")), \
         patch.object(svc, "_emby_reporting_schedule_media_enrich", side_effect=AssertionError("缓存命中不应排队")):
        stats = svc._build_emby_reporting_stats("http://emby", "key", days=30, user_id="u1")
    assert stats["summary"]["play_count"] == 1


def test_media_map_apply_and_persist(tmp_path):
    with patch.object(app_module, "CONFIG_DIR", str(tmp_path)):
        before = svc._EMBY_REPORTING_MAP_GENERATION
        svc._emby_reporting_media_map_update(
            svc._emby_reporting_media_key({"label": "示例电影", "kind": "电影"}),
            {"item_id": "movie-1", "image_tag": "tag-1", "year": "2026", "ts": time.time()},
        )
        assert svc._EMBY_REPORTING_MAP_GENERATION == before + 1
        rows = [
            {"label": "示例电影", "kind": "电影", "count": 3, "item_id": "", "image_tag": "", "year": ""},
            {"label": "别的电影", "kind": "电影", "count": 1, "item_id": "", "image_tag": "", "year": ""},
        ]
        svc._emby_reporting_apply_media_map(rows)
    assert rows[0]["item_id"] == "movie-1"
    assert rows[0]["image_tag"] == "tag-1"
    assert rows[0]["year"] == "2026"
    assert rows[1]["item_id"] == ""
    saved = json.loads((tmp_path / "emby_reporting_media_map.json").read_text(encoding="utf-8"))
    assert saved["entries"][svc._emby_reporting_media_key({"label": "示例电影", "kind": "电影"})]["item_id"] == "movie-1"


def test_schedule_skips_fresh_negative_and_queues_stale(tmp_path):
    _reset_enrich_state()
    now = time.time()
    with patch.object(app_module, "CONFIG_DIR", str(tmp_path)):
        svc._emby_reporting_media_map_update(
            svc._emby_reporting_media_key({"label": "搜不到", "kind": "电影"}),
            {"missing": True, "ts": now},
        )
        svc._emby_reporting_media_map_update(
            svc._emby_reporting_media_key({"label": "过期缺失", "kind": "电影"}),
            {"missing": True, "ts": now - svc._EMBY_REPORTING_MAP_TTL_MISSING - 10},
        )
        done = []
        rows = [
            {"label": "搜不到", "kind": "电影"},
            {"label": "过期缺失", "kind": "电影"},
            {"label": "新条目", "kind": "剧集"},
        ]
        with patch.object(svc, "_emby_reporting_enrich_resolve_job",
                          side_effect=lambda key, job: done.append(key) or {}), \
             patch.object(svc, "_EMBY_REPORTING_ENRICH_INTERVAL_SECONDS", 0):
            queued = svc._emby_reporting_schedule_media_enrich("http://emby", "key", "u1", rows)
            deadline = time.time() + 2
            while svc._EMBY_REPORTING_ENRICH_THREAD is not None and time.time() < deadline:
                time.sleep(0.01)
        assert queued == 2
    assert sorted(done) == sorted([
        svc._emby_reporting_media_key({"label": "过期缺失", "kind": "电影"}),
        svc._emby_reporting_media_key({"label": "新条目", "kind": "剧集"}),
    ])
    _reset_enrich_state()


def test_worker_resolves_item_and_persists_mapping(tmp_path):
    payload = {
        "Items": [{
            "Id": "movie-1",
            "Name": "示例电影",
            "OriginalTitle": "Example Movie",
            "Type": "Movie",
            "ProductionYear": 2026,
            "ImageTags": {"Primary": "poster-tag"},
        }]
    }
    key = svc._emby_reporting_media_key({"label": "示例电影", "kind": "电影"})
    job = ("http://emby", "key", "u1", {"label": "示例电影", "kind": "电影"})
    with patch.object(app_module, "CONFIG_DIR", str(tmp_path)), \
         patch.object(app_module, "_emby_request_json_cached", return_value=(True, payload, "")):
        entry = svc._emby_reporting_enrich_resolve_job(key, job)
    assert entry["item_id"] == "movie-1"
    assert entry["image_tag"] == "poster-tag"
    saved = json.loads((tmp_path / "emby_reporting_media_map.json").read_text(encoding="utf-8"))
    assert saved["entries"][key]["item_id"] == "movie-1"


def test_worker_records_error_and_missing_with_cooldown(tmp_path):
    key_err = svc._emby_reporting_media_key({"label": "超时片", "kind": "电影"})
    key_miss = svc._emby_reporting_media_key({"label": "无此片", "kind": "电影"})
    with patch.object(app_module, "CONFIG_DIR", str(tmp_path)):
        with patch.object(app_module, "_emby_request_json_cached", return_value=(False, None, "timeout")):
            err_entry = svc._emby_reporting_enrich_resolve_job(
                key_err, ("http://emby", "key", "u1", {"label": "超时片", "kind": "电影"}))
        with patch.object(app_module, "_emby_request_json_cached", return_value=(True, {"Items": []}, "")):
            miss_entry = svc._emby_reporting_enrich_resolve_job(
                key_miss, ("http://emby", "key", "u1", {"label": "无此片", "kind": "电影"}))
        now = time.time()
        assert err_entry.get("error") is True
        assert miss_entry.get("missing") is True
        entries = svc._emby_reporting_load_media_map()
        assert svc._emby_reporting_media_map_entry_fresh(entries[key_err], now) is True
        assert svc._emby_reporting_media_map_entry_fresh(entries[key_miss], now) is True
        assert svc._emby_reporting_media_map_entry_fresh(
            entries[key_miss], now + svc._EMBY_REPORTING_MAP_TTL_MISSING + 1) is False
