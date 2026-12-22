import asyncio
from unittest.mock import patch

import pytest

from app import bot_monitor
from app.api_guangya import ClientGuangya


LINK = 'https://www.guangyapan.com/s/share_abc'
CARD = f'📺 律界战争（2026）4K DV&HDR S01E01-E02 杜比全景声 内封简繁\n\n🔗\n{LINK}'


@pytest.mark.parametrize(('text', 'expected'), [
    (CARD, '律界战争 (2026)'),
    ('🎬 **片名：律界战争 (2026)**\n画质：4K', '律界战争 (2026)'),
    ('资源分享\n剧名：律界战争（2026）\n简介：剧情介绍', '律界战争 (2026)'),
    ('每日推荐\n剧名：律界战争（2026）\n简介：剧情介绍', '律界战争 (2026)'),
    ('片名：The Heart 2023 S02 1080p', 'The Heart (2023)'),
    ('律界战争 4K DV&HDR S01E01-E02', '律界战争'),
    ('标题：无年份剧名\n大小：12GB', '无年份剧名'),
    ('1917 (2019) 1080p', '1917 (2019)'),
    ('名称 ：【剧集】美人余 (2026)', '美人余 (2026)'),
    ('**名称** ： **【剧集】美人余 (2026)**', '美人余 (2026)'),
    ('📺 **名称 ：【剧集】美人余 (2026)** 4K', '美人余 (2026)'),
    ('名\u200b称\ufe0f ：【剧集】美人余（2026）', '美人余 (2026)'),
    ('【剧集】 名称：【电视剧】美人余 (2026)', '美人余 (2026)'),
    ('[电影] 片名：《测试电影》（2026）', '测试电影 (2026)'),
    ('名称：【动漫】【动画】测试番剧', '测试番剧'),
    ('名称：【综艺】测试节目 (2026)', '测试节目 (2026)'),
    ('【剧集】美人余 (2026)', '美人余 (2026)'),
    ('📁 【IMAX版】蜘蛛侠：崭新之日 (2026) (2026)', '蜘蛛侠：崭新之日 (2026)'),
    ('【IMAX】蜘蛛侠：崭新之日 (2026)', '蜘蛛侠：崭新之日 (2026)'),
    ('[IMAX版] 蜘蛛侠：崭新之日 (2026)', '蜘蛛侠：崭新之日 (2026)'),
    ('【4K】【杜比视界】测试影片 (2026)', '测试影片 (2026)'),
    ('【杜比全景声】测试影片 (2026)', '测试影片 (2026)'),
    ('【修复版】测试影片 (2026)', '测试影片 (2026)'),
    ('【高码资源】蒸蒸日上 (2026)', '蒸蒸日上 (2026)'),
    ('【蓝光原盘】测试影片 (2026)', '测试影片 (2026)'),
    ('名称：【剧集】【IMAX版】美人余 (2026)', '美人余 (2026)'),
    # Spec-looking words inside the title body are preserved.
    ('【我们的IMAX故事】 (2026)', '我们的IMAX故事 (2026)'),
    ('名称：【剧集】', ''),
    ('名称：【高码资源】蒸蒸日上 (2026)', '蒸蒸日上 (2026)'),
    ('**名称** ： **【高码资源】蒸蒸日上（2026）**', '蒸蒸日上 (2026)'),
    ('【资源更新】\n名称：【高码资源】蒸蒸日上 (2026)\n文件说明：更至04集', '蒸蒸日上 (2026)'),
    ('[剧集·光鸭] 美人余 (2026)\nS01E01-E06 4K WEB-DL', '美人余 (2026)'),
    ('📺 【剧集·光鸭】 美人余 (2026)\n' + LINK, '美人余 (2026)'),
    ('【我们的故事】 (2026)', '我们的故事 (2026)'),
    ('剧集人生 (2026)', '剧集人生 (2026)'),
    ('名称：电影人生 (2026)', '电影人生 (2026)'),
    (LINK + ' cid=123456', ''),
    ('🔗\n' + LINK + '\n提取码：abcd\ngypath=影视/2026', ''),
    ('光鸭云盘分享链接\n' + LINK, ''),
    ('简介：故事发生在 2026 年\n' + LINK, ''),
])
def test_extract_title(text, expected):
    assert bot_monitor._extract_guangya_folder_name(text) == expected


def test_guangya_title_switch_is_resolved_per_forwarded_channel():
    class Peer:
        channel_id = 2679791396

    class Header:
        from_id = Peer()

    class Message:
        fwd_from = Header()

    config = {
        'guangya_use_message_title': True,
        'restricted_channels': [{
            'channel_id': -1002679791396,
            'guangya_use_message_title': False,
        }],
    }
    assert not bot_monitor._guangya_title_naming_enabled(config, Message())


def test_guangya_title_switch_falls_back_to_global_for_unconfigured_channel():
    class Peer:
        channel_id = 123456

    class Header:
        from_id = Peer()

    class Message:
        fwd_from = Header()

    assert bot_monitor._guangya_title_naming_enabled(
        {'guangya_use_message_title': False, 'restricted_channels': []}, Message()
    ) is False


def item(file_id, name, is_dir=False):
    return {'id': file_id, 'name': name, 'is_dir': is_dir}


def test_card_transfer_replaces_obfuscated_wrapper_and_reuses_title_directory():
    client = ClientGuangya(access_token='token')
    root = [item('source', '律·界·战·争 (2026)', True)]
    children = [item('ep1', 'episode.mkv'), item('season2', 'Season 02', True)]
    season2_children = [item('s2e1', '律界战争 S02E01.mkv')]
    with patch.object(client, '_share_access_token', return_value=('access', '')), \
         patch.object(client, '_share_files_list', side_effect=[
             (root, ''), (children, ''), (season2_children, ''),
         ]) as listing, \
         patch.object(client, 'fs_files', return_value={'data': {'list': [
             {'fileId': 'existing', 'fileName': '律界战争 (2026)', 'resType': 2},
             {'fileId': 'season02', 'fileName': 'Season 02', 'resType': 2},
         ]}}), \
         patch.object(client, '_post', return_value={'code': 0}) as post, \
         patch.object(client, 'rename_files_with_title', return_value={}), \
         patch.object(bot_monitor, '_sync_guangya_tokens_to_config'):
        result = asyncio.run(bot_monitor._receive_guangya_share_link_auto_all(
            client, {}, LINK, target_cid='target',
            folder_name=bot_monitor._extract_guangya_folder_name(CARD),
        ))
    assert result['success']
    assert result['folder_name'] == '律界战争 (2026)'
    assert result['target_cid'] == 'existing'
    listing.assert_any_call('access', parent_id='source')
    restores = [call for call in post.call_args_list if call.args[0] == '/userres/v1/restore_share']
    # Plain file lands in the title folder; the shared season dir is expanded
    # into the existing 'Season 02' folder instead of creating a duplicate.
    assert [call.args[1] for call in restores] == [
        {'accessToken': 'access', 'fileIds': ['ep1'], 'parentId': 'existing'},
        {'accessToken': 'access', 'fileIds': ['s2e1'], 'parentId': 'season02'},
    ]


def _restore_share_call(post):
    return next(call for call in post.call_args_list if call.args[0] == '/userres/v1/restore_share')


@pytest.mark.parametrize('root', [
    [item('e1', 'E01.mkv'), item('e2', 'E02.mkv')],
    [item('s1', 'Season 01', True), item('s2', 'Season 02', True)],
    [item('s1', 'Season 01', True)],
])
def test_multiple_items_and_season_folders_preserve_structure(root):
    client = ClientGuangya(access_token='token')
    # Season dirs are expanded one level; each maps to its own destination.
    listing_side_effect = [(root, '')] + [
        ([item(f"{entry['id']}e1", 'E01.mkv')], '')
        for entry in root if entry.get('is_dir')
    ]
    with patch.object(client, '_share_access_token', return_value=('access', '')), \
         patch.object(client, '_share_files_list', side_effect=listing_side_effect) as listing, \
         patch.object(client, 'ensure_folder_path', return_value=('named', '')), \
         patch.object(client, 'fs_files', return_value={'code': 0, 'data': {'list': []}}), \
         patch.object(client, '_post', return_value={'code': 0}) as post:
        result = client.receive_share_link(LINK, target_cid='target', accept_all=True, folder_name='剧名')
    assert result['success']
    restores = [call.args[1] for call in post.call_args_list if call.args[0] == '/userres/v1/restore_share']
    if all(not entry.get('is_dir') for entry in root):
        # Plain files transfer as-is into the title folder.
        assert restores == [{'accessToken': 'access', 'fileIds': [x['id'] for x in root], 'parentId': 'named'}]
    else:
        # Season dirs are expanded into per-season folders (never duplicated).
        actual_ids = sorted(fid for call in restores for fid in call['fileIds'])
        assert actual_ids == sorted(f"{entry['id']}e1" for entry in root if entry.get('is_dir'))
        assert all(call['parentId'] == 'named' for call in restores)


def test_retransfer_skips_existing_episode_and_merges_duplicate_season_dir():
    """Re-transferring the same share must not create 'Season 1 (N)' folders or
    'name (N).mp4' copies: files whose episode already exists are skipped and
    the rest land in the existing season folder, even if the cloud had named
    it 'Season 1 (2)'."""
    client = ClientGuangya(access_token='token')
    share_root = [item('sw', '伟大的长征 (2026)', True)]
    wrapper_children = [item('sd', 'Season 1', True)]
    season_children = [item('f16', '16_4K.mp4'), item('f17', '17_4K.mp4')]

    def fs_files(parent_id='', **kwargs):
        listing = {
            'target': [
                {'fileId': 'title_dir', 'fileName': '伟大的长征 (2026)', 'resType': 2},
            ],
            'title_dir': [
                {'fileId': 's1dup', 'fileName': 'Season 1 (2)', 'resType': 2},
            ],
            's1dup': [
                {'fileId': 'old16', 'fileName': '伟大的长征 S01E16.mp4'},
            ],
        }
        return {'code': 0, 'data': {'list': listing.get(str(parent_id or ''), [])}}

    with patch.object(client, '_share_access_token', return_value=('access', '')), \
         patch.object(client, '_share_files_list', side_effect=[
             (share_root, ''), (wrapper_children, ''), (season_children, ''),
         ]), \
         patch.object(client, 'fs_files', side_effect=fs_files), \
         patch.object(client, '_post', return_value={'code': 0}) as post, \
         patch.object(client, 'rename_files_with_title', return_value={}):
        result = client.receive_share_link(
            LINK, target_cid='target', folder_name='伟大的长征 (2026)'
        )
    assert result['success']
    assert result['skipped_existing'] == 1
    restores = [call.args[1] for call in post.call_args_list if call.args[0] == '/userres/v1/restore_share']
    # Only the missing episode 17 is transferred, straight into the existing
    # season folder; no create_dir call may happen.
    assert restores == [{'accessToken': 'access', 'fileIds': ['f17'], 'parentId': 's1dup'}]
    assert not any(call.args[0] == '/userres/v1/file/create_dir' for call in post.call_args_list)


def test_retransfer_with_everything_existing_skips_restore_call():
    client = ClientGuangya(access_token='token')
    share_files = [item('f1', 'E01.mkv'), item('f2', 'E02.mkv')]

    def fs_files(parent_id='', **kwargs):
        listing = {
            'target': [{'fileId': 'title_dir', 'fileName': '剧名', 'resType': 2}],
            'title_dir': [
                {'fileId': 'x1', 'fileName': '剧名 S01E01.mp4'},
                {'fileId': 'x2', 'fileName': '剧名 S01E02.mp4'},
            ],
        }
        return {'code': 0, 'data': {'list': listing.get(str(parent_id or ''), [])}}

    with patch.object(client, '_share_access_token', return_value=('access', '')), \
         patch.object(client, '_share_files_list', return_value=(share_files, '')), \
         patch.object(client, 'fs_files', side_effect=fs_files), \
         patch.object(client, '_post', return_value={'code': 0}) as post, \
         patch.object(client, 'rename_files_with_title', return_value={}):
        result = client.receive_share_link(LINK, target_cid='target', accept_all=True, folder_name='剧名')
    assert result['success']
    assert result['skipped_existing'] == 2
    assert not any(call.args[0] == '/userres/v1/restore_share' for call in post.call_args_list)


def test_link_without_title_keeps_original_folder():
    client = ClientGuangya(access_token='token')
    with patch.object(client, '_share_access_token', return_value=('access', '')), \
         patch.object(client, '_share_files_list', return_value=([item('source', '原名', True)], '')) as listing, \
         patch.object(client, 'ensure_folder_path') as ensure, \
         patch.object(client, '_post', return_value={'code': 0}) as post:
        result = client.receive_share_link(LINK, target_cid='target', accept_all=True)
    assert result['success']
    ensure.assert_not_called()
    listing.assert_called_once_with('access')
    assert post.call_args.args[1]['fileIds'] == ['source']


@pytest.mark.parametrize('selected', [False, True])
def test_title_switch_off_keeps_shared_directory(selected):
    client = ClientGuangya(access_token='token')
    with patch.object(client, '_share_access_token', return_value=('access', '')), \
         patch.object(client, '_share_files_list', return_value=([item('source', '原名', True)], '')), \
         patch.object(client, 'ensure_folder_path') as ensure, \
         patch.object(client, '_post', return_value={'code': 0}) as post, \
         patch.object(bot_monitor, '_sync_guangya_tokens_to_config'):
        result = asyncio.run(bot_monitor._receive_guangya_share_link_with_timeout(
            client, {'guangya_use_message_title': False}, LINK,
            target_cid='target', folder_name='美人余 (2026)',
            file_ids=['source'] if selected else None,
        ))
    assert result['success']
    ensure.assert_not_called()
    assert result['folder_name'] == ''
    post.assert_called_once_with('/userres/v1/restore_share', {
        'accessToken': 'access', 'fileIds': ['source'], 'parentId': 'target',
    })


@pytest.mark.parametrize('children,error', [([], ''), ([], '读取失败')])
def test_empty_or_unreadable_wrapper_never_transfers(children, error):
    client = ClientGuangya(access_token='token')
    with patch.object(client, '_share_access_token', return_value=('access', '')), \
         patch.object(client, '_share_files_list', side_effect=[
             ([item('source', '原名', True)], ''), (children, error),
         ]), patch.object(client, 'ensure_folder_path') as ensure, \
         patch.object(client, '_post') as post:
        result = client.receive_share_link(LINK, target_cid='target', folder_name='标题')
    assert not result['success']
    ensure.assert_not_called()
    post.assert_not_called()


def test_create_directory_failure_does_not_fall_back_to_original_name():
    client = ClientGuangya(access_token='token')
    with patch.object(client, '_share_access_token', return_value=('access', '')), \
         patch.object(client, '_share_files_list', return_value=([item('e1', 'E01.mkv')], '')), \
         patch.object(client, 'fs_files', return_value={'code': 0, 'data': {'list': []}}), \
         patch.object(client, 'ensure_folder_path', return_value=('', '创建失败')), \
         patch.object(client, '_post') as post:
        result = client.receive_share_link(LINK, target_cid='target', folder_name='标题')
    assert result == {'success': False, 'message': '创建失败'}
    post.assert_not_called()


def test_manual_selection_only_reads_selected_wrapper():
    client = ClientGuangya(access_token='token')
    with patch.object(client, '_share_access_token', return_value=('access', '')), \
         patch.object(client, '_share_files_list', side_effect=[
             ([item('a', '原名', True), item('b', '别的剧', True)], ''),
             ([item('e1', 'E01.mkv')], ''),
         ]) as listing, patch.object(client, 'ensure_folder_path', return_value=('named', '')), \
         patch.object(client, '_post', return_value={'code': 0}) as post:
        result = client.receive_share_link(LINK, target_cid='target', file_ids=['a'], folder_name='标题')
    assert result['success']
    listing.assert_any_call('access', parent_id='a')
    assert _restore_share_call(post).args[1]['fileIds'] == ['e1']


def test_share_listing_reads_all_pages():
    client = ClientGuangya(access_token='token')
    with patch.object(client, '_public_post', side_effect=[
        {'code': 0, 'data': {'list': [{'fileId': str(i)} for i in range(100)], 'total': 195, 'cursor': 100, 'hasMore': True}},
        {'code': 0, 'data': {'list': [{'fileId': str(i)} for i in range(100, 195)], 'total': 195, 'cursor': 200, 'hasMore': None}},
    ]) as post:
        items, error = client._share_files_list('access', parent_id='source')
    assert not error
    assert len(items) == 195
    assert 'cursor' not in post.call_args_list[0].args[1]
    assert post.call_args_list[1].args[1]['cursor'] == 100
    assert all(call.args[1]['parentId'] == 'source' for call in post.call_args_list)


def test_share_listing_stops_at_exact_100_when_no_more():
    client = ClientGuangya(access_token='token')
    with patch.object(client, '_public_post', return_value={
        'code': 0,
        'data': {'list': [{'fileId': str(i)} for i in range(100)], 'total': 100, 'cursor': 100, 'hasMore': None},
    }) as post:
        items, error = client._share_files_list('access', parent_id='source')
    assert not error
    assert len(items) == 100
    assert post.call_count == 1


def test_share_listing_stops_on_stalled_cursor():
    client = ClientGuangya(access_token='token')
    with patch.object(client, '_public_post', side_effect=[
        {'code': 0, 'data': {'list': [{'fileId': str(i)} for i in range(100)], 'total': 250, 'cursor': 100, 'hasMore': True}},
        {'code': 0, 'data': {'list': [{'fileId': str(i)} for i in range(100, 200)], 'total': 250, 'cursor': 100, 'hasMore': True}},
    ]):
        items, error = client._share_files_list('access', parent_id='source')
    assert items == []
    assert '分页重复' in error


def test_fs_files_all_uses_cursor_and_guards_duplicate_pages():
    client = ClientGuangya(access_token='token')
    with patch.object(client, 'fs_files', side_effect=[
        {'code': 0, 'data': {'list': [{'fileId': str(i)} for i in range(100)], 'total': 120, 'cursor': 100, 'hasMore': True}},
        {'code': 0, 'data': {'list': [{'fileId': str(i)} for i in range(100, 120)], 'total': 120, 'cursor': 200, 'hasMore': None}},
    ]) as fs:
        items = client._fs_files_all('folder_1', strict=True)
    assert len(items) == 120
    assert fs.call_args_list[1].kwargs['cursor'] == 100

    with patch.object(client, 'fs_files', return_value={
        'code': 0, 'data': {'list': [{'fileId': str(i)} for i in range(100)]},
    }):
        with pytest.raises(RuntimeError, match='分页重复'):
            client._fs_files_all('folder_1', strict=True)


def test_page_error_does_not_return_partial_files():
    client = ClientGuangya(access_token='token')
    with patch.object(client, '_public_post', side_effect=[
        {'code': 0, 'data': {'list': [{'fileId': str(i)} for i in range(100)]}},
        {'code': 1, 'msg': '分页失败'},
    ]):
        items, error = client._share_files_list('access')
    assert items == []
    assert error == '分页失败'


def test_title_cannot_create_extra_path_components():
    name = ClientGuangya._safe_folder_name('../剧名/续集\\测试:特别篇?')
    assert name == '剧名 续集 测试 特别篇'
    assert len(ClientGuangya._safe_folder_name('剧' * 200).encode('utf-8')) <= 240


def test_new_title_folder_is_created_before_transfer():
    client = ClientGuangya(access_token='token')
    with patch.object(client, '_share_access_token', return_value=('access', '')), \
         patch.object(client, '_share_files_list', return_value=([item('e1', 'E01.mkv')], '')), \
         patch.object(client, 'fs_files', return_value={'code': 0, 'data': {'list': []}}), \
         patch.object(client, '_post', side_effect=[
             {'code': 0, 'data': {'fileId': 'new'}}, {'code': 0},
         ]) as post:
        result = client.receive_share_link(LINK, target_cid='target', folder_name='律界战争 (2026)')
    assert result['success']
    assert post.call_args_list[0].args == ('/userres/v1/file/create_dir', {
        'parentId': 'target', 'dirName': '律界战争 (2026)', 'failIfNameExist': True,
    })
    assert post.call_args_list[1].args == ('/userres/v1/restore_share', {
        'accessToken': 'access', 'fileIds': ['e1'], 'parentId': 'new',
    })


def test_repeated_full_page_fails_instead_of_looping_or_silently_truncating():
    client = ClientGuangya(access_token='token')
    with patch.object(client, '_public_post', return_value={
        'code': 0, 'data': {'list': [{'fileId': str(i)} for i in range(100)]},
    }) as post:
        items, error = client._share_files_list('access')
    assert not items
    assert '分页重复' in error
    assert post.call_count == 2


def test_plan_listing_failure_aborts_without_raw_restore():
    """When the destination listing keeps failing (e.g. cloud rate limit), the
    transfer must abort with a clear error instead of silently falling back to
    a raw restore that spawns 'Season 1 (N)' duplicates."""
    client = ClientGuangya(access_token='token')
    share_root = [item('sw', '伟大的长征 (2026)', True)]
    wrapper_children = [item('sd', 'Season 1', True)]
    with patch.object(client, '_share_access_token', return_value=('access', '')), \
         patch.object(client, '_share_files_list', side_effect=[
             (share_root, ''), (wrapper_children, ''),
         ]), \
         patch.object(client, 'ensure_folder_path', return_value=('named', '')), \
         patch.object(client, 'fs_files', return_value={'code': 145, 'msg': '操作过于频繁'}), \
         patch('app.api_guangya.time.sleep'), \
         patch.object(client, '_post', return_value={'code': 0}) as post:
        result = client.receive_share_link(LINK, target_cid='target', folder_name='伟大的长征 (2026)')
    assert not result['success']
    assert '去重检查失败' in result['message']
    assert '操作过于频繁' in result['message']
    assert not any(call.args[0] == '/userres/v1/restore_share' for call in post.call_args_list)


def test_season_children_listing_failure_aborts_without_raw_restore():
    """A failed listing of the shared season dir must not silently drop the
    season's files nor fall back to restoring the whole season dir."""
    client = ClientGuangya(access_token='token')
    share_root = [item('sw', '伟大的长征 (2026)', True)]
    wrapper_children = [item('sd', 'Season 1', True)]
    with patch.object(client, '_share_access_token', return_value=('access', '')), \
         patch.object(client, '_share_files_list', side_effect=[
             (share_root, ''), (wrapper_children, ''),
             ([], '获取分享文件列表失败'),
         ]), \
         patch.object(client, 'ensure_folder_path', return_value=('named', '')), \
         patch.object(client, 'fs_files', return_value={'code': 0, 'data': {'list': []}}), \
         patch.object(client, '_post', return_value={'code': 0}) as post:
        result = client.receive_share_link(LINK, target_cid='target', folder_name='伟大的长征 (2026)')
    assert not result['success']
    assert '去重检查失败' in result['message']
    assert not any(call.args[0] == '/userres/v1/restore_share' for call in post.call_args_list)


def test_plan_listing_retries_transient_failure_then_succeeds():
    """A single rate-limited listing response is retried; the transfer
    proceeds once the cloud answers."""
    client = ClientGuangya(access_token='token')
    share_files = [item('f1', 'E01.mkv')]
    calls = {'n': 0}

    def fs_files(parent_id='', **kwargs):
        calls['n'] += 1
        if calls['n'] == 1:
            return {'code': 145, 'msg': '操作过于频繁'}
        return {'code': 0, 'data': {'list': []}}

    with patch.object(client, '_share_access_token', return_value=('access', '')), \
         patch.object(client, '_share_files_list', return_value=(share_files, '')), \
         patch.object(client, 'ensure_folder_path', return_value=('named', '')), \
         patch.object(client, 'fs_files', side_effect=fs_files), \
         patch('app.api_guangya.time.sleep') as sleep_mock, \
         patch.object(client, '_post', return_value={'code': 0}) as post, \
         patch.object(client, 'rename_files_with_title', return_value={}):
        result = client.receive_share_link(LINK, target_cid='target', accept_all=True, folder_name='剧名')
    assert result['success']
    assert sleep_mock.called
    assert _restore_share_call(post).args[1]['fileIds'] == ['f1']


def test_resolve_and_ensure_folder_path_scan_past_first_100():
    client = ClientGuangya(access_token='token')
    page1 = [{'fileId': f'd{i}', 'fileName': f'剧集{i}', 'resType': 2} for i in range(100)]
    page2 = [{'fileId': 'target_101', 'fileName': '目标剧 (2026)', 'resType': 2}]
    with patch.object(client, 'fs_files', side_effect=[
        {'code': 0, 'data': {'list': page1, 'total': 101, 'cursor': 100, 'hasMore': True}},
        {'code': 0, 'data': {'list': page2, 'total': 101, 'cursor': 200, 'hasMore': None}},
    ]) as fs:
        fid, err = client.resolve_folder_path('目标剧 (2026)')
    assert not err
    assert fid == 'target_101'
    assert fs.call_args_list[1].kwargs['cursor'] == 100


def test_restore_share_splits_large_file_list_into_batches():
    client = ClientGuangya(access_token='token')
    eps = [item(f'e{i}', f'S01E{i:03d}.mkv') for i in range(1, 126)]
    with patch.object(client, '_share_access_token', return_value=('access', '')),          patch.object(client, '_share_files_list', return_value=(eps, '')),          patch.object(client, 'fs_files', return_value={'code': 0, 'data': {'list': []}}),          patch.object(client, '_post', side_effect=[
             {'code': 0, 'data': {'fileId': 'new_dir'}},
             {'code': 0}, {'code': 0}, {'code': 0},
         ]) as post:
        res = client.receive_share_link(LINK, target_cid='target', accept_all=True, folder_name='遮天 (2023)')
    assert res['success']
    restores = [c.args[1]['fileIds'] for c in post.call_args_list if c.args[0] == '/userres/v1/restore_share']
    assert [len(b) for b in restores] == [50, 50, 25]


def test_share_files_list_retries_transient_rate_limit():
    client = ClientGuangya(access_token='token')
    with patch.object(client, '_public_post', side_effect=[
        {'code': 145, 'msg': '操作过于频繁'},
        {'code': 0, 'data': {'list': [{'fileId': '1'}], 'total': 1, 'hasMore': None}},
    ]) as pub, patch('app.api_guangya.time.sleep') as sleep_mock:
        items, err = client._share_files_list('access', parent_id='s1')
    assert not err
    assert len(items) == 1
    assert pub.call_count == 2
    assert sleep_mock.call_count == 1


def test_new_title_folder_is_not_created_when_share_season_listing_fails():
    client = ClientGuangya(access_token='token')
    share_root = [item('sw', '遮天 (2023)', True)]
    wrapper_children = [item('sd', 'Season 1', True)]
    with patch.object(client, '_share_access_token', return_value=('access', '')),          patch.object(client, '_share_files_list', side_effect=[
             (share_root, ''), (wrapper_children, ''), ([], '分享文件列表分页重复，请稍后重试'),
         ]),          patch.object(client, 'fs_files', return_value={'code': 0, 'data': {'list': []}}),          patch.object(client, '_post', return_value={'code': 0}) as post:
        res = client.receive_share_link(LINK, target_cid='target', folder_name='遮天 (2023)')
    assert not res['success']
    assert '去重检查失败' in res['message']
    assert not any(c.args[0] == '/userres/v1/file/create_dir' for c in post.call_args_list)


def test_nested_wrapper_directories_unwrap_up_to_three_levels():
    client = ClientGuangya(access_token='token')
    with patch.object(client, '_share_access_token', return_value=('access', '')),          patch.object(client, '_share_files_list', side_effect=[
             ([item('w1', '分享合集', True)], ''),
             ([item('w2', '遮天 (2023)', True)], ''),
             ([item('e1', 'S01E01.mkv')], ''),
         ]),          patch.object(client, 'fs_files', return_value={'code': 0, 'data': {'list': []}}),          patch.object(client, '_post', side_effect=[
             {'code': 0, 'data': {'fileId': 'new_dir'}}, {'code': 0},
         ]) as post:
        res = client.receive_share_link(LINK, target_cid='target', folder_name='遮天 (2023)')
    assert res['success']
    restores = [c.args[1]['fileIds'] for c in post.call_args_list if c.args[0] == '/userres/v1/restore_share']
    assert restores == [['e1']]


def test_rename_reports_listing_failure_instead_of_silently_skipping():
    client = ClientGuangya(access_token='token')
    with patch.object(client, 'fs_files', return_value={'code': 145, 'msg': '操作过于频繁'}),          patch('app.api_guangya.time.sleep'):
        res = client.rename_files_with_title('folder_1', '遮天 (2023)')
    assert res['failed'] == 1
    assert '操作过于频繁' in res['items'][0]['message']
