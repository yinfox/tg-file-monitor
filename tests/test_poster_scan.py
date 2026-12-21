import json
import threading
from unittest.mock import Mock, patch
from datetime import datetime, timezone

import pytest
from app.poster_scan import PosterScan
from app.poster_guard import PosterGuard, PosterPaused
import app.app as app_module


def test_completed_baseline_becomes_incremental_and_periodic_review(tmp_path):
    now = [10000.0]
    path = str(tmp_path / 'guard.json')
    def guard():
        return PosterGuard(path, threading.Event(), clock=lambda: now[0])
    first = PosterScan(guard(), ['server', 'portrait'], ['a'], review_hours=1)
    first.save_page({'items': [], 'scanned_count': 500, 'has_more': True, 'next_start_index': 500})
    resumed = PosterScan(guard(), ['server', 'portrait'], ['a'], review_hours=1)
    assert resumed.entry['cursor'] == 500
    assert resumed.since is None
    now[0] = 10050
    resumed.save_page({'items': [], 'scanned_count': 3, 'has_more': False})
    recent = PosterScan(guard(), ['server', 'portrait'], ['a'], review_hours=1)
    assert recent.entry['mode'] == 'recent'
    assert recent.since == 9700
    now[0] += 3601
    reviewed = PosterScan(guard(), ['server', 'portrait'], ['a'], review_hours=1)
    assert reviewed.entry['mode'] == 'full'
    assert reviewed.entry['cursor'] == 0
    different = PosterScan(guard(), ['server', 'landscape'], ['a'], review_hours=1)
    assert different.entry['watermark'] == 0


def test_pending_page_survives_405_and_partial_processing(tmp_path):
    now = [10000.0]
    path = str(tmp_path / 'guard.json')
    guard = PosterGuard(path, threading.Event(), clock=lambda: now[0])
    scan = PosterScan(guard, 'scope', ['a', 'b'])
    scan.save_page({'items': [{'id': 'one'}, {'id': 'two'}], 'scanned_count': 9, 'has_more': True, 'next_start_index': 9})
    scan.acknowledge('one', True)
    with pytest.raises(PosterPaused):
        guard.inspect('HTTP 405')
    restarted = PosterScan(PosterGuard(path, threading.Event(), clock=lambda: now[0]), 'scope', ['a', 'b'])
    assert restarted.entry['cursor'] == 9
    assert [i['id'] for i in restarted.ready_candidates()] == ['two']
    restarted.rotate()
    other = PosterScan(PosterGuard(path, threading.Event()), 'scope', ['a', 'b'])
    assert other.library == 'b'


def test_failed_candidates_are_deferred_and_retained(tmp_path):
    now = [10000.0]
    guard = PosterGuard(str(tmp_path / 'guard.json'), threading.Event(), clock=lambda: now[0])
    scan = PosterScan(guard, 'scope', ['a'])
    scan.save_page({'items': [{'id': 'bad'}, {'id': 'good'}], 'scanned_count': 2, 'has_more': False})
    guard.finish_item('bad', 'timeout')
    scan.acknowledge('bad', False)
    scan.acknowledge('good', True)
    assert not scan.ready_candidates()
    now[0] += 21601
    assert scan.ready_candidates()[0]['id'] == 'bad'


def test_recent_scan_stops_at_watermark_without_requesting_older_pages():
    cutoff = datetime(2026, 10, 6, tzinfo=timezone.utc).timestamp()
    items = [dict(Id='new', Type='Movie', DateCreated='2026-10-07T00:00:00Z'),
             dict(Id='old', Type='Movie', DateCreated='2026-10-05T00:00:00Z')]
    with patch.object(app_module, '_emby_request_json', return_value=(True, {'Items': items, 'TotalRecordCount': 10000}, '')) as fetch:
        result, err = app_module._emby_fetch_poster_candidates('http://emby', 'key', 'user', created_since=cutoff)
    assert not err
    assert [i['id'] for i in result['items']] == ['new']
    assert not result['has_more']
    assert fetch.call_count == 1
    assert fetch.call_args.kwargs['params']['SortBy'] == 'DateCreated,SortName'


def test_scan_limit_below_page_size_is_honored():
    with patch.object(app_module, '_emby_request_json', return_value=(True, {'Items': [], 'TotalRecordCount': 0}, '')) as fetch:
        app_module._emby_fetch_poster_candidates('http://emby', 'key', 'user', scan_limit=7)
    assert fetch.call_args.kwargs['params']['Limit'] == '7'


def test_scheduler_resumes_pending_before_new_scan_after_405(tmp_path):
    config = {'drama_calendar': {'emby_gap_fill': {'poster_scheduler_max_items': 1}}}
    runtime = dict(base_url='http://emby', api_key='key', user_id='u', emby_cfg={})
    page = {'items': [{'id': 'one'}], 'scanned_count': 8, 'has_more': True, 'next_start_index': 8}
    def blocked(runtime, cfg, guard, item):
        guard.inspect('HTTP 405')
    with patch.object(app_module, 'CONFIG_DIR', str(tmp_path)), \
         patch.object(app_module, '_EMBY_POSTER_SCHEDULER_STOP_EVENT', threading.Event()), \
         patch.object(app_module.PosterGuard, 'pace'), \
         patch.object(app_module, '_resolve_emby_poster_api_runtime', return_value=(runtime, '')), \
         patch.object(app_module, '_emby_fetch_poster_candidates', return_value=(page, '')) as fetch, \
         patch.object(app_module, '_process_scheduled_poster_candidate', side_effect=blocked) as process:
        first = app_module._run_emby_poster_scheduler_once(config)
        assert first['paused']
        state_file = tmp_path / 'emby_poster_guard.json'
        state = json.loads(state_file.read_text())
        state['blocked_until'] = 0  # Advance past cooling for this deterministic test.
        state_file.write_text(json.dumps(state))
        process.side_effect = None
        process.return_value = True
        resumed = app_module._run_emby_poster_scheduler_once(config)
        assert resumed['succeeded'] == 1
        assert resumed['next_cursor'] == 8
        assert fetch.call_count == 1
        assert resumed['pending'] == 0


def test_scan_settings_form_roundtrip_and_validation():
    with app_module.app.test_request_context(method='POST', data={
        'drama_emby_poster_scheduler_scan_limit': '123',
        'drama_emby_poster_scheduler_review_hours': '24',
    }):
        cfg = app_module._emby_gap_cfg_from_form({})
    assert cfg['poster_scheduler_scan_limit'] == 123
    assert cfg['poster_scheduler_review_hours'] == 24
    normalized = app_module._normalize_emby_gap_fill_config({
        'poster_scheduler_scan_limit': 0, 'poster_scheduler_review_hours': 'bad'})
    assert normalized['poster_scheduler_scan_limit'] == 0
    assert normalized['poster_scheduler_review_hours'] == 168


def test_pending_item_with_new_poster_does_not_extract():
    runtime = dict(base_url='http://emby', api_key='key', user_id='u', emby_cfg={})
    with patch.object(app_module, '_emby_fetch_poster_item_detail', return_value=(
        {'Id': 'one', 'Type': 'Movie', 'ImageTags': {'Primary': 'new'}}, '')), \
         patch.object(app_module, '_create_emby_poster_preview') as preview:
        from unittest.mock import Mock
        guard = Mock()
        assert app_module._process_scheduled_poster_candidate(runtime, {}, guard, {'id': 'one'})
        preview.assert_not_called()


def test_empty_folder_candidate_is_terminal_and_not_retried():
    runtime = dict(base_url='http://emby', api_key='key', user_id='u', emby_cfg={})
    candidate = {'id': 'folder-1'}
    guard = Mock()
    with patch.object(app_module, '_emby_fetch_poster_item_detail', return_value=(
        {'Id': 'folder-1', 'Type': 'Folder', 'Name': 'empty'}, '')), \
         patch.object(app_module, '_create_emby_poster_preview', return_value=({}, '该文件夹内没有可用于截帧的视频')):
        assert not app_module._process_scheduled_poster_candidate(runtime, {}, guard, candidate)
    assert candidate['_terminal_failure'] is True
    guard.finish_item.assert_called_once_with(
        'folder-1', '该文件夹内没有可用于截帧的视频', terminal=True
    )


def test_missing_emby_item_is_terminal_and_not_retried():
    runtime = dict(base_url='http://emby', api_key='key', user_id='u', emby_cfg={})
    candidate = {'id': 'gone'}
    guard = Mock()
    with patch.object(app_module, '_emby_fetch_poster_item_detail', return_value=(
        {}, 'HTTP 404: 找不到文件')):
        assert not app_module._process_scheduled_poster_candidate(runtime, {}, guard, candidate)
    assert candidate['_terminal_failure'] is True
    guard.finish_item.assert_called_once_with('gone', 'HTTP 404: 找不到文件', terminal=True)


def test_missing_video_stream_404_is_terminal():
    # 源文件已不存在的 404 重试永远不会成功，应按终态处理并从队列丢弃。
    assert app_module._is_terminal_poster_candidate_error(
        '视频截帧失败：https://emby/Videos/gone/stream: Server returned 404 Not Found'
    )


def test_missing_poster_scan_skips_orientation_and_image_open(tmp_path):
    folder = tmp_path / 'covered_folder'
    folder.mkdir()
    (folder / 'poster.jpg').write_bytes(b'fake-jpeg')
    payload = {
        'TotalRecordCount': 3,
        'Items': [
            {'Id': 'folder-1', 'Name': '已有文件夹海报', 'Type': 'Folder', 'Path': str(folder)},
            {'Id': 'movie-has', 'Name': '已有电影海报', 'Type': 'Movie', 'ImageTags': {'Primary': 'tag'}},
            {'Id': 'movie-missing', 'Name': '缺海报电影', 'Type': 'Movie'},
        ],
    }
    with patch.object(app_module, '_emby_request_json', return_value=(True, payload, '')), \
         patch.object(app_module, '_emby_poster_orientation', side_effect=AssertionError('must not compute orientation')), \
         patch('PIL.Image.open', side_effect=AssertionError('must not open poster image')):
        result, err = app_module._emby_fetch_poster_candidates(
            'http://emby', 'key', 'user', poster_filter='missing'
        )
    assert not err
    assert [item['id'] for item in result['items']] == ['movie-missing']


def test_folder_poster_detection_uses_direct_isfile_without_listdir(tmp_path):
    lower_dir = tmp_path / 'lower'
    upper_dir = tmp_path / 'upper'
    lower_dir.mkdir()
    upper_dir.mkdir()
    (lower_dir / 'poster.jpg').write_bytes(b'lower')
    (upper_dir / 'Poster.jpg').write_bytes(b'upper')
    with patch.object(app_module.os, 'listdir', side_effect=AssertionError('must not call listdir')):
        assert app_module._emby_folder_has_image_file({'Id': '1', 'Type': 'Folder', 'Path': str(lower_dir)})
        assert app_module._emby_folder_has_image_file({'Id': '2', 'Type': 'Folder', 'Path': str(upper_dir)})


def test_manual_scan_skips_cloudnas_and_fuse_mounts_and_uses_emby_metadata(tmp_path):
    guard = PosterGuard(str(tmp_path / 'guard.json'), threading.Event(), mode='manual')
    token = app_module.ACTIVE_POSTER_GUARD.set(guard)
    emby_cfg = {
        'poster_path_mappings': [
            {'emby_path': '/media/123云盘', 'local_path': '/CloudNAS/123云盘'},
        ],
    }
    item = {
        'Id': 'folder-cloud',
        'Name': '网盘文件夹',
        'Type': 'Folder',
        'Path': '/media/123云盘/电影/A',
        'ImageTags': {'Primary': 'cloud-tag'},
        'PrimaryImageAspectRatio': 1.778,
    }
    payload = {'TotalRecordCount': 1, 'Items': [item]}

    def safe_isdir(path):
        assert not str(path).startswith('/CloudNAS'), f'must not touch CloudNAS: {path}'
        return False

    def safe_isfile(path):
        assert not str(path).startswith('/CloudNAS'), f'must not touch CloudNAS: {path}'
        return False

    try:
        with patch.object(app_module, '_emby_poster_read_mountinfo', return_value=[('/mnt/cloud', 'fuse.cloudfs')]):
            assert app_module._emby_poster_is_cloud_mount_path('/mnt/cloud/a')
            assert app_module._emby_poster_is_cloud_mount_path('/CloudNAS/123云盘/电影/A')
            assert not app_module._emby_poster_is_cloud_mount_path('/media/123云盘/电影/A')
        with patch.object(app_module, '_emby_request_json', return_value=(True, payload, '')), \
             patch.object(app_module, '_emby_poster_read_mountinfo', return_value=[]), \
             patch.object(app_module.os.path, 'isdir', side_effect=safe_isdir), \
             patch.object(app_module.os.path, 'isfile', side_effect=safe_isfile), \
             patch.object(app_module.os, 'listdir', side_effect=AssertionError('must not call listdir')):
            result, err = app_module._emby_fetch_poster_candidates(
                'http://emby',
                'key',
                'user',
                item_type='folder',
                emby_cfg=emby_cfg,
                poster_filter='landscape',
            )
    finally:
        app_module.ACTIVE_POSTER_GUARD.reset(token)

    assert not err
    assert [entry['id'] for entry in result['items']] == ['folder-cloud']
    assert result['items'][0]['poster_orientation'] == 'landscape'


def test_single_item_preview_check_can_probe_cloud_mount_without_listdir():
    item = {'Id': 'folder-cloud', 'Type': 'Folder', 'Path': '/CloudNAS/123云盘/电影/A'}
    probed_files = []

    def fake_isdir(path):
        return path == '/CloudNAS/123云盘/电影/A'

    def fake_isfile(path):
        probed_files.append(path)
        return path == '/CloudNAS/123云盘/电影/A/poster.jpg'

    with patch.object(app_module.os.path, 'isdir', side_effect=fake_isdir), \
         patch.object(app_module.os.path, 'isfile', side_effect=fake_isfile), \
         patch.object(app_module.os, 'listdir', side_effect=AssertionError('must not call listdir')):
        assert app_module._emby_folder_has_image_file(item, allow_cloud_mounts=True)
    assert probed_files == ['/CloudNAS/123云盘/电影/A/poster.jpg']


def test_poster_scan_uses_larger_page_size_and_honors_route_limit(tmp_path):
    with patch.object(app_module, '_emby_request_json', return_value=(True, {'Items': [], 'TotalRecordCount': 0}, '')) as fetch:
        app_module._emby_fetch_poster_candidates('http://emby', 'key', 'user', scan_limit=2000)
    assert fetch.call_args.kwargs['params']['Limit'] == '1000'

    client = app_module.app.test_client()
    with client.session_transaction() as session:
        session['logged_in'] = True
    runtime = {'base_url': 'http://emby', 'api_key': 'key', 'user_id': 'user', 'emby_cfg': {}}
    result = {'items': [], 'scanned_count': 0, 'total_count': 0, 'next_start_index': None, 'has_more': False}
    with patch.object(app_module, 'CONFIG_DIR', str(tmp_path)), \
         patch.object(app_module, 'load_config', return_value={}), \
         patch.object(app_module, '_resolve_emby_poster_api_runtime', return_value=(runtime, '')), \
         patch.object(app_module, '_emby_fetch_poster_candidates', return_value=(result, '')) as candidates_mock:
        response = client.get('/api/emby/poster/items?scan_limit=8000')
    assert response.status_code == 200
    assert candidates_mock.call_args.kwargs['scan_limit'] == 8000


def test_poster_guard_pace_zero_skips_disk_save(tmp_path):
    guard = PosterGuard(str(tmp_path / 'guard.json'), threading.Event(), clock=lambda: 1000.0)
    with patch.object(guard, 'save', side_effect=AssertionError('must not save when interval is 0')):
        guard.pace('next_metadata_at', 0)
