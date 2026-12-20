"""混合库 Folder 无视频空壳：静默跳过 + 删除空目录。"""
import threading
from unittest.mock import patch

import app.app as app_module
from app.poster_guard import PosterGuard


def make_guard(tmp_path):
    return PosterGuard(str(tmp_path / 'guard.json'), threading.Event())


RUNTIME = {'base_url': 'http://emby', 'api_key': 'key', 'user_id': 'uid', 'emby_cfg': {}}
EMPTY_ERR = '该文件夹内没有可用于截帧的视频'


def base_cfg(**extra):
    cfg = {'poster_scheduler_image_mode': 'auto',
           'poster_scheduler_replace_existing': False,
           'poster_scheduler_remove_dead_items': False}
    cfg.update(extra)
    return cfg


def run_folder(guard, cfg, folder_path, error=EMPTY_ERR, item_type='Folder'):
    candidate = {'id': '919008', 'type': item_type}
    item = {'Id': '919008', 'Name': '测试文件夹', 'Type': item_type, 'Path': str(folder_path)}
    logs = []
    with patch.object(app_module, '_emby_fetch_poster_item_detail', return_value=(item, '')), \
         patch.object(app_module, '_emby_item_has_image_type', return_value=False), \
         patch.object(app_module, '_create_emby_poster_preview', return_value=({}, error)), \
         patch.object(app_module, '_emby_delete_item', return_value=(False, '')) as delete, \
         patch.object(app_module, '_append_emby_manage_log', side_effect=lambda lines: logs.extend(lines)):
        success = app_module._process_scheduled_poster_candidate(RUNTIME, cfg, guard, candidate)
    return success, candidate, logs


def test_empty_folder_is_skipped_silently_and_removed(tmp_path):
    folder = tmp_path / 'av' / 'tg' / '#标签 #合集'
    folder.mkdir(parents=True)
    guard = make_guard(tmp_path)
    success, candidate, logs = run_folder(
        guard, base_cfg(poster_scheduler_remove_dead_items=True), folder)
    assert not success
    assert candidate.get('_terminal_failure') is True
    assert candidate.get('_removed') is True
    assert not folder.exists()
    assert len(logs) == 1
    assert '[INFO]' in logs[0] and '[WARN]' not in logs[0]


def test_image_only_folder_is_removed_with_nfo_and_subdirs(tmp_path):
    folder = tmp_path / 'av' / 'tg' / 'title'
    (folder / 'sub').mkdir(parents=True)
    (folder / '1.jpg').write_bytes(b'jpg')
    (folder / '2.nfo').write_text('<movie/>', encoding='utf-8')
    (folder / 'sub' / '3-poster.jpg').write_bytes(b'jpg')
    guard = make_guard(tmp_path)
    success, candidate, logs = run_folder(
        guard, base_cfg(poster_scheduler_remove_dead_items=True), folder)
    assert candidate.get('_removed') is True
    assert not folder.exists()
    assert '[INFO]' in logs[0]


def test_folder_with_video_is_skipped_but_not_deleted(tmp_path):
    folder = tmp_path / 'av' / 'tg' / 'title'
    folder.mkdir(parents=True)
    (folder / '1.strm').write_text('/CloudNAS/115open/av/tg/x/1.mp4', encoding='utf-8')
    (folder / '1.jpg').write_bytes(b'jpg')
    guard = make_guard(tmp_path)
    success, candidate, logs = run_folder(
        guard, base_cfg(poster_scheduler_remove_dead_items=True), folder)
    assert not success
    assert candidate.get('_terminal_failure') is True
    assert '_removed' not in candidate
    assert (folder / '1.strm').exists()
    assert '[WARN]' not in logs[0] and '[INFO]' in logs[0]


def test_folder_with_unknown_file_is_not_deleted(tmp_path):
    folder = tmp_path / 'av' / 'tg' / 'title'
    folder.mkdir(parents=True)
    (folder / 'note.log').write_text('x', encoding='utf-8')
    guard = make_guard(tmp_path)
    success, candidate, logs = run_folder(
        guard, base_cfg(poster_scheduler_remove_dead_items=True), folder)
    assert '_removed' not in candidate
    assert (folder / 'note.log').exists()


def test_empty_folder_kept_when_remove_option_disabled(tmp_path):
    folder = tmp_path / 'av' / 'tg' / 'empty'
    folder.mkdir(parents=True)
    guard = make_guard(tmp_path)
    success, candidate, logs = run_folder(guard, base_cfg(), folder)
    assert not success
    assert candidate.get('_terminal_failure') is True
    assert '_removed' not in candidate
    assert folder.exists()
    assert '[WARN]' not in logs[0] and '[INFO]' in logs[0]


def test_prune_refuses_symlink_and_shallow_path(tmp_path):
    real = tmp_path / 'av' / 'tg' / 'real'
    real.mkdir(parents=True)
    link = tmp_path / 'av' / 'tg' / 'link'
    link.symlink_to(real)
    item = {'Id': '1', 'Type': 'Folder', 'Path': str(link)}
    removed, note = app_module._emby_prune_empty_poster_folder(item, {})
    assert not removed
    assert '符号链接' in note or '拒绝' in note or '本机未找到' in note
    item2 = {'Id': '2', 'Type': 'Folder', 'Path': '/media'}
    removed2, _ = app_module._emby_prune_empty_poster_folder(item2, {})
    assert not removed2


def test_movie_no_video_error_is_still_warn(tmp_path):
    folder = tmp_path / 'av' / 'tg' / 'movie'
    folder.mkdir(parents=True)
    guard = make_guard(tmp_path)
    success, candidate, logs = run_folder(
        guard, base_cfg(poster_scheduler_remove_dead_items=True), folder, item_type='Movie')
    assert not success
    assert '_removed' not in candidate
    assert '[WARN]' in logs[0]
