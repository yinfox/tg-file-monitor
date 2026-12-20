import json
import re
import tempfile
from pathlib import Path
from unittest.mock import patch

import app.app as app_module
from app.avdb_module import (
    AvdbClient,
    normalize_avdb_config,
    run_avdb_automation,
)
from app.services import avdb_service


def _base_config(avdb_cfg=None):
    return {
        "telegram": {"api_id": 1, "api_hash": "hash", "session_name": "telegram_monitor"},
        "channels_to_forward": [],
        "restricted_channels": [],
        "file_monitoring_tasks": [],
        "bot": {"token": ""},
        "avdb": avdb_cfg or {},
    }


def _logged_in_client():
    client = app_module.app.test_client()
    with client.session_transaction() as sess:
        sess["logged_in"] = True
    return client


def test_rename_rules_strip_spaces_and_save_rejects_invalid_regex():
    cfg = normalize_avdb_config({
        "tasks": [{
            "id": "t1",
            "name": "规则测试",
            "enabled": True,
            "save_path": "/AV",
            "rename_rules": ["  ^foo\\s+  =>   bar  "],
        }]
    })
    assert cfg["tasks"][0]["rename_rules"] == [{"pattern": "^foo\\s+", "replacement": "bar"}]
    # 再往返一次不应增加空格
    roundtrip = normalize_avdb_config({
        "tasks": [{
            **cfg["tasks"][0],
            "rename_rules": [f"{r['pattern']} => {r['replacement']}" for r in cfg["tasks"][0]["rename_rules"]],
        }]
    })
    assert roundtrip["tasks"][0]["rename_rules"] == [{"pattern": "^foo\\s+", "replacement": "bar"}]

    with tempfile.TemporaryDirectory() as tmpdir:
        config_path = Path(tmpdir) / "config.json"
        original_cfg = _base_config({"base_url": "https://avdb.example", "api_key": "k"})
        config_path.write_text(json.dumps(original_cfg), encoding="utf-8")
        with patch.object(app_module, "CONFIG_FILE", str(config_path)):
            client = _logged_in_client()
            resp = client.post("/avdb", data={
                "action": "save",
                "base_url": "https://avdb.example",
                "tasks_json": json.dumps([{
                    "id": "t1",
                    "name": "坏正则",
                    "enabled": True,
                    "downloader": "115",
                    "save_path": "/AV",
                    "rename_rules": ["[unclosed => x"],
                }], ensure_ascii=False),
            }, follow_redirects=False)
            assert resp.status_code == 302
        saved = json.loads(config_path.read_text(encoding="utf-8"))
        assert "tasks" not in saved["avdb"]


def test_scheduler_preserves_running_flag_when_manual_lock_is_held():
    with patch.object(app_module, "_AVDB_SCHEDULER_THREAD", None):
        app_module._AVDB_RUN_LOCK.acquire()
        try:
            app_module._set_avdb_scheduler_state(running=True, last_message="manual running")
            with patch.object(app_module, "load_config", return_value=_base_config({"enabled": False})):
                app_module._ensure_avdb_scheduler_started()
                state = app_module.get_avdb_scheduler_state()
            assert state["running"] is True
            assert state["enabled"] is False
            assert state["next_run_at"] == "未启用"

            # 测试 _avdb_scheduler_loop 在 enabled=False 及等待期间都不会覆写 running=False
            checks = iter([False, True])
            with patch.object(app_module, "load_config", return_value=_base_config({"enabled": False})), \
                 patch.object(app_module._AVDB_SCHEDULER_STOP_EVENT, "is_set", side_effect=lambda: next(checks, True)), \
                 patch.object(app_module._AVDB_SCHEDULER_STOP_EVENT, "wait", return_value=True):
                avdb_service._avdb_scheduler_loop()
            assert app_module._AVDB_SCHEDULER_STATE["running"] is True
            assert app_module._AVDB_SCHEDULER_STATE["next_run_at"] == "已停止"

            checks_wait = iter([False, True])
            with patch.object(app_module, "load_config", return_value=_base_config({"enabled": True, "interval_minutes": 30})), \
                 patch.object(app_module._AVDB_SCHEDULER_STOP_EVENT, "is_set", side_effect=lambda: next(checks_wait, True)), \
                 patch.object(app_module._AVDB_SCHEDULER_STOP_EVENT, "wait", return_value=True):
                avdb_service._avdb_scheduler_loop()
            assert app_module._AVDB_SCHEDULER_STATE["running"] is True
            assert app_module._AVDB_SCHEDULER_STATE["enabled"] is True
        finally:
            app_module._AVDB_RUN_LOCK.release()
            app_module._set_avdb_scheduler_state(running=False)


def test_saving_disabled_syncs_scheduler_state_immediately():
    with tempfile.TemporaryDirectory() as tmpdir:
        config_path = Path(tmpdir) / "config.json"
        config_path.write_text(json.dumps(_base_config({"enabled": True, "base_url": "https://avdb.example", "api_key": "k"})), encoding="utf-8")
        app_module._set_avdb_scheduler_state(enabled=True, running=False, next_run_at="2026-12-20 12:00:00")
        with patch.object(app_module, "CONFIG_FILE", str(config_path)):
            client = _logged_in_client()
            resp = client.post("/avdb", data={
                "action": "save",
                "base_url": "https://avdb.example",
                "tasks_json": "[]",
            })
            assert resp.status_code == 302
        assert app_module._AVDB_SCHEDULER_STATE["enabled"] is False
        assert app_module._AVDB_SCHEDULER_STATE["next_run_at"] == "未启用"


def test_search_rejects_blank_keyword_and_run_validates_prerequisites():
    with tempfile.TemporaryDirectory() as tmpdir:
        config_path = Path(tmpdir) / "config.json"
        config_path.write_text(json.dumps(_base_config({"base_url": "", "api_key": "", "tasks": []})), encoding="utf-8")
        with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
             patch.object(AvdbClient, "search_torrents") as mock_search, \
             patch.object(app_module, "_start_avdb_background_task") as mock_start:
            client = _logged_in_client()
            r_search = client.post("/avdb", data={"action": "search", "keyword": "   "})
            assert r_search.status_code == 302
            mock_search.assert_not_called()

            r_run = client.post("/avdb", data={"action": "run"})
            assert r_run.status_code == 302
            mock_start.assert_not_called()

        config_path.write_text(json.dumps(_base_config({"base_url": "https://avdb.example", "api_key": "k", "tasks": []})), encoding="utf-8")
        with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
             patch.object(app_module, "_start_avdb_background_task") as mock_start:
            client = _logged_in_client()
            r_run = client.post("/avdb", data={"action": "run"})
            assert r_run.status_code == 302
            mock_start.assert_not_called()


def test_api_test_and_api_download_tid():
    with tempfile.TemporaryDirectory() as tmpdir:
        config_path = Path(tmpdir) / "config.json"
        log_path = Path(tmpdir) / "avdb.log"
        config_path.write_text(json.dumps(_base_config({
            "base_url": "https://saved.example",
            "api_key": "saved-key",
            "tasks": [{
                "id": "task-a",
                "name": "测试任务",
                "enabled": True,
                "downloader": "115",
                "save_path": "/AV/A",
            }],
        })), encoding="utf-8")
        with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
             patch.object(app_module, "AVDB_LOG_FILE", str(log_path)):
            client = _logged_in_client()

            bad_test = client.post("/api/avdb/test", json={"base_url": "ftp://bad.example", "api_key": "temp"})
            assert bad_test.status_code == 400
            assert bad_test.get_json()["ok"] is False

            with patch.object(AvdbClient, "stats", return_value={"tables": [{"alias": "国内成人", "site": "s1", "count": 9}]}) as mock_stats:
                ok_test = client.post("/api/avdb/test", json={"base_url": "https://temp.example", "api_key": "temp-key", "timeout_seconds": 15})
            assert ok_test.status_code == 200
            assert ok_test.get_json()["ok"] is True
            assert ok_test.get_json()["sections"][0]["name"] == "国内成人"
            mock_stats.assert_called_once()

            bad_tid_zero = client.post("/api/avdb/download_tid", json={"tid": 0, "task_id": "task-a"})
            assert bad_tid_zero.status_code == 400
            bad_tid_text = client.post("/api/avdb/download_tid", json={"tid": "abc", "task_id": "task-a"})
            assert bad_tid_text.status_code == 400

            with patch.object(AvdbClient, "manual_download", return_value={"code": 0}) as mock_dl:
                ok_dl = client.post("/api/avdb/download_tid", json={"tid": 12345, "task_id": "task-a"})
            assert ok_dl.status_code == 200
            assert ok_dl.get_json()["ok"] is True
            mock_dl.assert_called_once()
            assert "tid=12345" in log_path.read_text(encoding="utf-8")


def test_status_api_scopes_counts_to_configured_tasks():
    with tempfile.TemporaryDirectory() as tmpdir:
        config_path = Path(tmpdir) / "config.json"
        state_path = Path(tmpdir) / "avdb_state.json"
        config_path.write_text(json.dumps(_base_config({
            "enabled": False,
            "base_url": "https://avdb.example",
            "api_key": "k",
            "tasks": [{
                "id": "task-active",
                "name": "活跃任务",
                "enabled": True,
                "save_path": "/AV",
                "whitelist_keywords": "A\nB",
            }],
        })), encoding="utf-8")
        state_path.write_text(json.dumps({
            "tasks": {
                "task-active": {
                    "submitted_tids": ["1", "2"],
                    "submitted_magnets": [],
                    "keyword_baselines": {"a": {}},
                    "history": [{"at": "2026-12-20 10:00:00", "status": "success", "message": "ok"}],
                },
                "task-removed": {
                    "submitted_tids": ["10", "11", "12", "13", "14"],
                    "submitted_magnets": [],
                    "keyword_baselines": {"x": {}, "y": {}, "z": {}},
                    "history": [
                        {"at": "2026-12-19 10:00:00", "status": "success", "message": "old1"},
                        {"at": "2026-12-19 11:00:00", "status": "success", "message": "old2"},
                    ],
                },
            }
        }), encoding="utf-8")
        with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
             patch.object(app_module, "AVDB_STATE_FILE", str(state_path)):
            client = _logged_in_client()
            resp = client.get("/api/avdb/status")
        assert resp.status_code == 200
        payload = resp.get_json()
        assert payload["submitted_count"] == 2
        assert payload["baseline_count"] == 1
        assert payload["history_total"] == 1
        assert payload["task_count"] == 1
        assert payload["enabled_task_count"] == 1
        assert payload["keyword_count"] == 2


def test_avdb_page_template_contracts():
    with tempfile.TemporaryDirectory() as tmpdir:
        config_path = Path(tmpdir) / "config.json"
        state_path = Path(tmpdir) / "avdb_state.json"
        config_path.write_text(json.dumps(_base_config({"base_url": "https://avdb.example", "api_key": "k"})), encoding="utf-8")
        state_path.write_text(json.dumps({}), encoding="utf-8")
        with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
             patch.object(app_module, "AVDB_STATE_FILE", str(state_path)):
            client = _logged_in_client()
            resp = client.get("/avdb")
        assert resp.status_code == 200
        html = resp.get_data(as_text=True)
        assert "pages/avdb.js" in html
        assert "avdbEditorAdvancedDetails" in html
        assert "avdb-edit-task" in html
        assert 'onsubmit="return confirm' not in html
        # 确保无内联 JS <script>（仅允许带 src 或 type="application/json" 的标签）
        inline_scripts = [
            match.group(0)
            for match in re.finditer(r"<script\b([^>]*)>(.*?)</script>", html, flags=re.IGNORECASE | re.DOTALL)
            if "src=" not in match.group(1).lower()
            and 'type="application/json"' not in match.group(1).lower()
            and "type='application/json'" not in match.group(1).lower()
            and match.group(2).strip()
        ]
        # 只检查页面本身是否引入了 AVdb 内联脚本，确保无 avdbTaskEditorModal/poll 内联脚本
        assert all("avdbTaskEditorModal" not in s and "avdbStatusRow" not in s for s in inline_scripts)


def test_run_avdb_automation_requires_base_url_when_tasks_enabled():
    with tempfile.TemporaryDirectory() as tmpdir:
        result = run_avdb_automation(
            {"api_key": "secret", "tasks": [{"id": "t1", "name": "t1", "enabled": True, "save_path": "/AV"}]},
            state_file=str(Path(tmpdir) / "state.json"),
            log_file=str(Path(tmpdir) / "avdb.log"),
        )
        assert result["ok"] is False
        assert "API 地址未配置" in result["message"]


def test_execute_avdb_run_sweeps_only_enabled_unique_rar_dirs():
    with tempfile.TemporaryDirectory() as tmpdir:
        dir_a = Path(tmpdir) / "a"
        dir_b = Path(tmpdir) / "b"
        dir_a.mkdir()
        dir_b.mkdir()
        log_path = Path(tmpdir) / "avdb.log"
        cfg = {
            "avdb": {
                "base_url": "https://avdb.example",
                "api_key": "k",
                "tasks": [
                    {"id": "t1", "name": "A1", "enabled": True, "save_path": str(dir_a)},
                    {"id": "t2", "name": "A2", "enabled": True, "save_path": str(dir_a)},
                    {"id": "t3", "name": "B-disabled", "enabled": False, "save_path": str(dir_b)},
                ],
            }
        }
        with patch.object(app_module, "AVDB_LOG_FILE", str(log_path)), \
             patch.object(app_module, "_run_avdb_in_child_process", return_value={"ok": True, "status": "success", "message": "ok", "summary": {}}), \
             patch.object(app_module, "extract_rar_archives_in_directory", return_value={"scanned": 0, "extracted": 0, "failed": 0}) as mock_extract:
            avdb_service._execute_avdb_run(cfg, "manual")
        called_paths = [call.args[0] for call in mock_extract.call_args_list]
        assert called_paths == [str(dir_a.resolve())] or called_paths == [str(dir_a)]
