import os
from unittest.mock import patch

import file_monitor as fm


def test_standard_task_dir_skips_scandir_when_worker_pool_full(tmp_path):
    (tmp_path / "movie.mkv").write_bytes(b"data")
    task = {
        "source_dir": str(tmp_path),
        "destination_dir": str(tmp_path / "dst"),
        "action": "move",
        "enable_second_transfer": False,
    }
    pending = {object(): {"kind": "local", "path": "/busy/1"}, object(): {"kind": "local", "path": "/busy/2"}}

    with patch.object(os, "scandir", side_effect=AssertionError("should not call scandir when pool is full")):
        fm._process_standard_task_dir(
            task=task,
            config={},
            cookie_115="",
            client_115=None,
            client_115_lock=None,
            task_clients_by_cookie={},
            extension_whitelist=[],
            dir_state_check_interval=0,
            monitored_file_states={},
            scan_seen=set(),
            pending_transfers=pending,
            active_transfer_paths=set(),
            max_workers=5,
            local_workers=2,
            transfer_executor=None,
            local_executor=None,
        )


def test_get_directory_state_scandir_matches_whitelist_and_excludes_incomplete(tmp_path):
    sub = tmp_path / "Season 1"
    sub.mkdir()
    (sub / "ep01.mkv").write_bytes(b"123456")
    (sub / "ep02.mp4").write_bytes(b"1234")
    (sub / "ep03.mkv.part").write_bytes(b"999999")
    (sub / "note.txt").write_bytes(b"abc")

    state = fm.get_directory_state(str(tmp_path), ["mkv", "mp4"])
    assert state["file_count"] == 2
    assert state["total_size"] == 10


def test_atomic_manifests_and_fast_matchers(tmp_path):
    sub = tmp_path / "sub"
    sub.mkdir()
    (sub / "video.mp4").write_bytes(b"hello")
    (sub / ".hidden.mp4").write_bytes(b"skip")

    media = fm._atomic_media_manifest(str(tmp_path), ["mp4"])
    stage = fm._atomic_stage_manifest(str(tmp_path))
    assert media == {os.path.join("sub", "video.mp4"): 5}
    assert stage == {os.path.join("sub", "video.mp4"): 5}

    assert fm._is_incomplete_download_name("movie.mkv.part") is True
    assert fm._is_incomplete_download_name("movie.mkv.!qb") is True
    assert fm._is_incomplete_download_name("movie.mkv") is False
    assert fm._has_hidden_path_part("a/.secret/b.mp4") is True
    assert fm._has_hidden_path_part("a/b/c.mp4") is False
