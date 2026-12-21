"""Regression tests for deep optimization of the file sync module."""

from __future__ import annotations

import errno
import json
import os
import sqlite3
from concurrent.futures import Future
from pathlib import Path
from unittest.mock import Mock, patch

import app.app as app_module
import file_monitor as fm
from app.routes import ops_routes


def _make_staging_env(tmp_path, monkeypatch):
    source = tmp_path / "source.mp4"
    source.write_bytes(b"complete-video-payload")
    account = tmp_path / "cloud"
    inbox = account / "inbox"
    inbox.mkdir(parents=True)
    monkeypatch.setattr(fm, "CONFIG_DIR", str(tmp_path / "config"))
    monkeypatch.setattr(fm, "_ensure_cloudfs_destination_ready", lambda _path: str(account))
    monkeypatch.setattr(fm, "_cloudfs_destination_status", lambda _path: (True, str(account)))
    monkeypatch.setattr(fm, "_cloudfs_account_root", lambda _path: str(account))
    monkeypatch.setattr(
        fm,
        "_cloudfs_mount_key",
        lambda path: str(account) if str(path).startswith(str(account)) else "",
    )
    monkeypatch.setattr(fm, "log_message", lambda *args, **kwargs: None)
    client = Mock()
    client.confirm_remote_persistence.return_value = (True, "verified")
    client.fs_files_cooling_down.return_value = False
    return source, account, inbox, client


def test_blacklist_filter_propagates_across_state_scan_and_local_action(tmp_path):
    src = tmp_path / "series"
    src.mkdir()
    (src / "ep01.mkv").write_bytes(b"video")
    (src / "note.txt").write_bytes(b"skip-me")
    dst = tmp_path / "dst"
    dst.mkdir()

    state = fm.get_directory_state(str(src), ["txt"], filter_mode="blacklist")
    assert state["file_count"] == 1
    assert state["total_size"] == 5

    # Standard task dir skips blacklisted single file and tracks allowed directory.
    txt_file = tmp_path / "readme.txt"
    txt_file.write_bytes(b"ignore")
    monitored = {}
    scan_seen = set()
    task = {
        "source_dir": str(tmp_path),
        "destination_dir": str(dst),
        "action": "copy",
        "extension_whitelist": ["txt"],
        "extension_filter_mode": "blacklist",
        "stable_time": 9999,
        "dir_stable_time": 9999,
    }
    completed = fm._process_standard_task_dir(
        task=task,
        config={},
        cookie_115="",
        client_115=None,
        client_115_lock=None,
        task_clients_by_cookie={},
        extension_whitelist=["txt"],
        dir_state_check_interval=0,
        monitored_file_states=monitored,
        scan_seen=scan_seen,
        pending_transfers={},
        active_transfer_paths=set(),
        max_workers=2,
        local_workers=2,
        transfer_executor=None,
        local_executor=None,
    )
    assert completed is True
    assert str(txt_file) not in scan_seen
    assert str(src) in scan_seen

    # Local directory copy honors blacklist mode instead of treating txt as whitelist.
    out = tmp_path / "copied_out"
    ok = fm.perform_local_action(
        str(src),
        "series",
        str(out),
        "copy",
        "rename",
        extension_whitelist=["txt"],
        extension_filter_mode="blacklist",
    )
    assert ok is True
    assert (out / "ep01.mkv").exists()
    assert not (out / "note.txt").exists()


def test_publish_cloudfs_file_cleans_stage_shell_and_handles_fsync_and_overwrite(
    tmp_path, monkeypatch
):
    source, account, inbox, client = _make_staging_env(tmp_path, monkeypatch)
    target = inbox / source.name
    target.write_bytes(b"stale-old-content")

    real_rename = os.rename
    rename_calls = {"count": 0}

    def flaky_rename(src, dst):
        rename_calls["count"] += 1
        if rename_calls["count"] == 1:
            raise OSError(errno.EEXIST, "stale target exists", dst)
        return real_rename(src, dst)

    with patch.object(fm.os, "fsync", side_effect=OSError(errno.EOPNOTSUPP, "no fsync")), patch.object(
        fm.os, "rename", side_effect=flaky_rename
    ), patch.object(fm.shutil, "copy2", side_effect=AssertionError("must never fall back to copy")):
        ok = fm.perform_local_action(
            str(source),
            source.name,
            str(inbox),
            "copy",
            "overwrite",
            client_115=client,
        )

    assert ok is True
    assert rename_calls["count"] == 2
    assert target.read_bytes() == source.read_bytes()
    staging_root = account / fm._cloudfs_staging_dirname()
    assert not staging_root.exists(), "stage shell, shard, and staging root should all be removed"


def test_stage_metadata_cache_evicts_fifo_and_forgets_stage(tmp_path, monkeypatch):
    monkeypatch.setattr(fm, "_ATOMIC_STAGE_METADATA_CACHE_LIMIT", 2)
    with fm._atomic_stage_metadata_cache_lock:
        fm._atomic_stage_metadata_cache.clear()

    src = tmp_path / "ep.mp4"
    src.write_bytes(b"payload")
    stages = []
    for idx in range(3):
        stage = tmp_path / f"stage-{idx}"
        stage.mkdir()
        target = stage / "ep.mp4"
        target.write_bytes(b"payload")
        stages.append((stage, target))
        fm._atomic_stage_remember_metadata(
            str(stage), "ep.mp4", str(src), str(target), {"size": 7, "sha1": f"SHA{idx}"}
        )

    assert fm._atomic_stage_cached_metadata(str(stages[0][0]), "ep.mp4", str(src), str(stages[0][1])) == {}
    assert fm._atomic_stage_cached_metadata(str(stages[1][0]), "ep.mp4", str(src), str(stages[1][1])) == {
        "size": 7,
        "sha1": "SHA1",
    }
    assert fm._atomic_stage_cached_metadata(str(stages[2][0]), "ep.mp4", str(src), str(stages[2][1])) == {
        "size": 7,
        "sha1": "SHA2",
    }

    fm._atomic_stage_forget_metadata(str(stages[1][0]))
    assert fm._atomic_stage_cached_metadata(str(stages[1][0]), "ep.mp4", str(src), str(stages[1][1])) == {}


def test_open_receipt_db_enables_wal_and_closes_connection(tmp_path, monkeypatch):
    cfg_dir = tmp_path / "cfg"
    monkeypatch.setattr(fm, "CONFIG_DIR", str(cfg_dir))
    fm._INITIALIZED_RECEIPT_DBS.clear()

    with fm._open_receipt_db() as db:
        mode = db.execute("PRAGMA journal_mode").fetchone()[0]
        assert mode.lower() == "wal"
        db.execute("INSERT OR REPLACE INTO receipts VALUES (?, ?)", ("k1", "fp1"))

    # Connection must be closed after exiting context manager.
    try:
        db.execute("SELECT 1")
    except sqlite3.ProgrammingError as exc:
        assert "closed" in str(exc).lower()
    else:
        raise AssertionError("SQLite connection was not closed")


def test_rename_jav_files_prevents_same_batch_case_collision():
    renamed_calls = []

    class FakeClient:
        def list_folder_items(self, _cid, offset=0, limit=1150):
            return {
                "success": True,
                "items": [
                    {"id": "1", "name": "ABC-123 title one.mp4", "is_dir": False, "mtime": 0},
                    {"id": "2", "name": "abc-123 title two.mp4", "is_dir": False, "mtime": 0},
                ],
            }

        def rename_item(self, item_id, new_name):
            renamed_calls.append((item_id, new_name))
            return {"success": True}

    with patch.object(fm, "log_message"):
        renamed, scanned, err = fm._rename_jav_files_in_115_folder(FakeClient(), "cid-1", min_age_seconds=0)

    assert scanned == 2
    assert renamed == 1
    assert renamed_calls == [("1", "ABC-123.mp4")]
    assert "目标名已存在" in err


def test_compute_sha1_none_backs_off_and_target_cid_is_normalized(tmp_path):
    src = tmp_path / "ep.mkv"
    src.write_bytes(b"data")
    dst = tmp_path / "dst"
    dst.mkdir()
    client = Mock()
    task = {
        "enable_second_transfer": True,
        "second_transfer_cooldown": 0,
        "target_cid": "U_1_98765",
    }

    with patch.object(fm, "compute_sha1", return_value=None), patch.object(fm, "log_message"):
        res = fm.process_stable_item(
            str(src),
            "ep.mkv",
            str(dst),
            "copy",
            "rename",
            task,
            True,
            False,
            {"size": 4, "mtime": os.path.getmtime(src)},
            client,
            0.0,
        )
    assert res["success"] is False
    assert res["retry_after"] > 0
    client.check_file_exists.assert_not_called()

    client.check_file_exists.return_value = {
        "success": True,
        "can_transfer": True,
        "already_exists": True,
        "transferred": True,
    }
    with patch.object(fm, "compute_sha1", return_value="DEADBEEF"), patch.object(fm, "log_message"):
        res2 = fm.process_stable_item(
            str(src),
            "ep.mkv",
            str(dst),
            "copy",
            "rename",
            task,
            True,
            False,
            {"size": 4, "mtime": os.path.getmtime(src)},
            client,
            0.0,
        )
    assert res2["success"] is True
    assert client.check_file_exists.call_args.kwargs["target"] == "U_1_98765"


def test_standard_scan_marks_backoff_seen_and_preserves_in_progress_state(tmp_path):
    video = tmp_path / "busy.mkv"
    video.write_bytes(b"payload")
    dst = tmp_path / "dst"
    dst.mkdir()
    task = {
        "source_dir": str(tmp_path),
        "destination_dir": str(dst),
        "action": "copy",
        "enable_second_transfer": False,
        "stable_time": 10,
    }
    scope = (str(tmp_path), str(dst), "copy")
    state_key = (scope, str(video))
    monitored = {
        state_key: {
            "state": {"size": 7, "mtime": os.stat(video).st_mtime},
            "time": 0.0,
            "is_dir": False,
            "in_progress": True,
            "retry_after": 9999999999.0,
            "remote_retry_failures": 3,
            "last_check": 12.0,
            "last_success": 0.0,
            "dir_state_last_check": 0.0,
        }
    }
    scan_seen = set()
    completed = fm._process_standard_task_dir(
        task=task,
        config={},
        cookie_115="",
        client_115=None,
        client_115_lock=None,
        task_clients_by_cookie={},
        extension_whitelist=[],
        dir_state_check_interval=0,
        monitored_file_states=monitored,
        scan_seen=scan_seen,
        pending_transfers={},
        active_transfer_paths=set(),
        max_workers=2,
        local_workers=2,
        transfer_executor=None,
        local_executor=None,
    )
    assert completed is True
    assert str(video) in scan_seen
    assert monitored[state_key]["in_progress"] is True
    assert monitored[state_key]["remote_retry_failures"] == 3

    # Also verify _advance_monitored_item_state preserves in_progress/retry metadata when waiting.
    state_key2 = (scope, str(video) + ".other")
    monitored[state_key2] = {
        "state": {"size": 1, "mtime": 1.0},
        "time": 100.0,
        "is_dir": False,
        "in_progress": True,
        "retry_after": 500.0,
        "remote_retry_failures": 2,
    }
    fm._advance_monitored_item_state(
        task=task,
        config={},
        cookie_115="",
        client_115=None,
        client_115_lock=None,
        task_clients_by_cookie={},
        filepath=str(video) + ".other",
        filename="other.mkv",
        destination_dir=str(dst),
        action_type="copy",
        handle_duplicate="rename",
        is_file=True,
        is_dir=False,
        current_state={"size": 2, "mtime": 2.0},
        state_key=state_key2,
        now_mono=101.0,
        monitored_file_states=monitored,
        executor_kind="local",
        max_workers=2,
        local_workers=2,
        transfer_executor=None,
        local_executor=None,
        pending_transfers={},
        active_transfer_paths=set(),
        item_label="文件",
    )
    assert monitored[state_key2]["in_progress"] is True
    assert monitored[state_key2]["retry_after"] == 500.0
    assert monitored[state_key2]["remote_retry_failures"] == 2

    # When pool is full, scan returns False.
    busy_pending = {Future(): {"executor_kind": "local"}, Future(): {"executor_kind": "local"}}
    assert (
        fm._process_standard_task_dir(
            task=task,
            config={},
            cookie_115="",
            client_115=None,
            client_115_lock=None,
            task_clients_by_cookie={},
            extension_whitelist=[],
            dir_state_check_interval=0,
            monitored_file_states=monitored,
            scan_seen=set(),
            pending_transfers=busy_pending,
            active_transfer_paths=set(),
            max_workers=2,
            local_workers=2,
            transfer_executor=None,
            local_executor=None,
        )
        is False
    )


def test_monitor_files_reuses_primary_client_and_evicts_stale_cookie(tmp_path):
    created_cookies = []

    class FakeClient115:
        def __init__(self, cookie):
            self.cookie = cookie
            created_cookies.append(cookie)

    class StopMonitor(BaseException):
        pass

    class DummyExecutor:
        def __init__(self, max_workers, thread_name_prefix):
            self.name = thread_name_prefix

        def submit(self, fn, *args):
            return Future()

        def shutdown(self, wait=False):
            pass

    src = tmp_path / "src"
    src.mkdir()
    (src / "a.mkv").write_bytes(b"ok")
    configs = [
        {
            "115_cookie": "cookie-1",
            "file_monitoring_tasks": [
                {
                    "source_dir": str(src),
                    "destination_dir": str(tmp_path / "dst"),
                    "action": "copy",
                    "enable_second_transfer": True,
                    "stable_time": 0,
                }
            ],
        },
        {
            "115_cookie": "cookie-2",
            "file_monitoring_tasks": [],
        },
    ]
    call_idx = {"n": 0}

    def next_config():
        idx = call_idx["n"]
        call_idx["n"] += 1
        return configs[min(idx, len(configs) - 1)]

    def fake_sleep(_sec):
        if call_idx["n"] >= 2:
            raise StopMonitor()

    with patch.object(fm, "load_config", side_effect=next_config), patch.object(
        fm, "Client115", FakeClient115
    ), patch.object(fm, "ThreadPoolExecutor", DummyExecutor), patch.object(
        fm, "_start_cloudfs_staging_reclaim_thread"
    ), patch.object(fm.time, "sleep", side_effect=fake_sleep):
        try:
            fm.monitor_files()
        except StopMonitor:
            pass

    # Primary cookie-1 was instantiated only once (reused from task_clients_by_cookie).
    assert created_cookies == ["cookie-1", "cookie-2"]


def test_guangya_flash_folder_cache_is_bounded(monkeypatch):
    monkeypatch.setattr(fm, "_GUANGYA_FLASH_FOLDER_CACHE_LIMIT", 2)
    fm._GUANGYA_FLASH_FOLDER_CACHE.clear()

    client = Mock()
    client.ensure_folder_path.side_effect = lambda rel: (f"id-{rel}", "")
    assert fm._guangya_flash_ensure_folder(client, "/m", "a") == ("id-a", "")
    assert fm._guangya_flash_ensure_folder(client, "/m", "b") == ("id-b", "")
    assert fm._guangya_flash_ensure_folder(client, "/m", "c") == ("id-c", "")
    assert list(fm._GUANGYA_FLASH_FOLDER_CACHE.keys()) == [("/m", "b"), ("/m", "c")]


def test_webui_metrics_and_no_restart_on_invalid_or_noop_posts(tmp_path):
    cfg_path = tmp_path / "config.json"
    browse_root = tmp_path / "browse"
    browse_root.mkdir()
    base_cfg = {
        "telegram": {"api_id": 1, "api_hash": "hash", "session_name": "telegram_monitor"},
        "channels_to_forward": [],
        "restricted_channels": [],
        "bot": {"token": ""},
        "file_monitoring_tasks": [
            {
                "source_dir": "/s1",
                "destination_dir": "/d1",
                "action": "copy",
                "enable_second_transfer": True,
                "recursive_file_sync": True,
                "enabled": True,
            },
            {
                "source_dir": "/s2",
                "destination_dir": "/d2",
                "action": "copy",
                "enable_second_transfer": True,
                "enabled": True,
            },
        ],
    }
    cfg_path.write_text(json.dumps(base_cfg), encoding="utf-8")

    view = ops_routes._build_file_config_view(app_module, base_cfg, {"blocked_total": 0})
    assert view["total_count"] == 2
    assert view["second_transfer_count"] == 1

    client = app_module.app.test_client()
    with client.session_transaction() as sess:
        sess["logged_in"] = True

    with patch.object(app_module, "CONFIG_FILE", str(cfg_path)), patch.object(
        app_module, "get_file_monitor_status", return_value="运行中"
    ), patch.object(app_module, "_restart_file_monitor_after_config_change") as restart_mock:
        # Invalid browse path in /file_config/global -> must not restart.
        r1 = client.post(
            "/file_config/global",
            data={"action": "update_global", "allowed_browse_path": str(tmp_path / "nonexistent")},
        )
        assert r1.status_code == 302
        restart_mock.assert_not_called()

        # Unknown action in /file_config/global -> must not restart.
        r2 = client.post("/file_config/global", data={"action": "unknown"})
        assert r2.status_code == 302
        restart_mock.assert_not_called()

        # Delete missing task in /file_config -> must not restart.
        r3 = client.post(
            "/file_config",
            data={"action": "delete", "source_dir": "/not-exist"},
        )
        assert r3.status_code == 302
        restart_mock.assert_not_called()

        # Duplicate task add -> must not restart.
        r4 = client.post(
            "/file_config",
            data={
                "action": "add",
                "source_dir": "/s2",
                "destination_dir": "/d2",
                "action_type": "copy",
                "stable_time": "10",
                "dir_stable_time": "30",
                "mid_copy_check_interval": "30",
                "mid_copy_chunk_size_mb": "8",
            },
        )
        assert r4.status_code == 302
        restart_mock.assert_not_called()

        # Valid global update -> must restart once.
        r5 = client.post(
            "/file_config/global",
            data={
                "action": "update_global",
                "allowed_browse_path": str(browse_root),
                "file_monitor_max_workers": "3",
                "file_monitor_local_workers": "2",
                "file_monitor_rar_max_workers": "1",
            },
        )
        assert r5.status_code == 302
        restart_mock.assert_called_once()
