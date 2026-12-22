import asyncio

import pytest

from app import bot_monitor


LINK = 'https://www.guangyapan.com/s/1973290029655359550_abc'


class FakeGuangyaClient:
    """最小假客户端：模拟「首轮转存后分享里才补进新文件」的竞态。"""

    def __init__(self, share_ids_sequence):
        # share_ids_sequence: 每次 _share_files_list 遍历返回的文件 ID 集合序列
        self._share_ids_sequence = list(share_ids_sequence)
        self.restored = []          # [(target_cid, file_ids)]
        self.renamed = []           # [(folder_id, folder_name)]
        self.ensured = []           # [(folder_name, parent_id)]

    # --- 分享遍历（供 _walk_guangya_share_file_ids 使用） ---
    @staticmethod
    def parse_share_link(link):
        return 'share1', ''

    def _share_access_token(self, share_id, code=''):
        return 'token', ''

    def _share_files_list(self, token, parent_id=''):
        ids = self._share_ids_sequence.pop(0) if self._share_ids_sequence else set()
        return [{'id': i, 'name': f'{i}.mp4', 'is_dir': False} for i in sorted(ids)], ''

    # --- 恢复/改名 ---
    def ensure_folder_path(self, folder_name, parent_id=''):
        self.ensured.append((folder_name, parent_id))
        return 'folder_1', ''

    def receive_share_link(self, link, target_cid='', file_ids=None, accept_all=False, **kw):
        self.restored.append((target_cid, list(file_ids or [])))
        return {'success': True, 'target_cid': target_cid}

    def rename_files_with_title(self, folder_id, folder_name):
        self.renamed.append((folder_id, folder_name))
        return {'renamed': 1, 'skipped': 0, 'conflicts': 0, 'failed': 0, 'items': []}


@pytest.mark.parametrize(('raw', 'expected'), [
    (None, [180]),            # 缺省：3 分钟后复查一次
    ('', []),                 # 显式留空：关闭
    ('0', []),                # 0：关闭
    ('300', [300]),
    ('180,600', [180, 600]),
    ('10', [30]),             # 下限 30 秒
    ('99999', [3600]),        # 上限 3600 秒
    ('abc,240', [240]),       # 非法项跳过
])
def test_get_guangya_recheck_delays(raw, expected):
    config = {} if raw is None else {'guangya_transfer_recheck_delays': raw}
    assert bot_monitor._get_guangya_recheck_delays(config) == expected


def test_recheck_loop_restores_only_new_files():
    # 快照后分享先后补进 03、04：第一次复查补 03，第二次复查只补 04
    client = FakeGuangyaClient([
        {'01', '02', '03'},   # 第一次复查遍历
        {'01', '02', '03', '04'},  # 第二次复查遍历
    ])
    bot_monitor._GUANGYA_RECHECK_TASKS.pop(LINK, None)
    asyncio.run(bot_monitor._guangya_transfer_recheck_loop(
        client, {}, LINK, '朝九晚六 (2026)', 'base_cid',
        snapshot_ids={'01', '02'}, delays=[0, 0]))
    assert client.restored == [('folder_1', ['03']), ('folder_1', ['04'])]
    assert client.ensured == [('朝九晚六 (2026)', 'base_cid')] * 2
    assert len(client.renamed) == 2


def test_recheck_loop_no_new_files_is_noop():
    client = FakeGuangyaClient([{'01', '02'}])
    asyncio.run(bot_monitor._guangya_transfer_recheck_loop(
        client, {}, LINK, '朝九晚六 (2026)', 'base_cid',
        snapshot_ids={'01', '02'}, delays=[0]))
    assert client.restored == []
    assert client.ensured == []


def test_recheck_loop_list_failure_keeps_going():
    class FlakyClient(FakeGuangyaClient):
        def _share_files_list(self, token, parent_id=''):
            return [], '分享文件列表分页重复，请稍后重试'

    client = FlakyClient([])
    asyncio.run(bot_monitor._guangya_transfer_recheck_loop(
        client, {}, LINK, '朝九晚六 (2026)', 'base_cid',
        snapshot_ids={'01'}, delays=[0, 0]))
    assert client.restored == []


def test_schedule_skips_without_folder_name_or_base_cid():
    client = FakeGuangyaClient([])
    bot_monitor._GUANGYA_RECHECK_TASKS.clear()

    async def run():
        # 无 folder_name：不调度
        bot_monitor._schedule_guangya_transfer_recheck(
            client, {}, LINK, {'target_cid': 'cid1'}, {'success': True})
        # 无 target_cid：不调度
        bot_monitor._schedule_guangya_transfer_recheck(
            client, {}, LINK, {'folder_name': 'X (2026)'}, {'success': True})
        await asyncio.sleep(0)

    asyncio.run(run())
    assert bot_monitor._GUANGYA_RECHECK_TASKS.get(LINK) is None
    assert client.restored == []


def test_schedule_disabled_by_config():
    client = FakeGuangyaClient([])
    bot_monitor._GUANGYA_RECHECK_TASKS.clear()

    async def run():
        bot_monitor._schedule_guangya_transfer_recheck(
            client, {'guangya_transfer_recheck_delays': '0'}, LINK,
            {'target_cid': 'cid1', 'folder_name': 'X (2026)'}, {'success': True})
        await asyncio.sleep(0)

    asyncio.run(run())
    assert bot_monitor._GUANGYA_RECHECK_TASKS.get(LINK) is None


def test_recheck_loop_routes_season_files_into_season_subdir():
    from app.api_guangya import ClientGuangya

    class SeasonClient(FakeGuangyaClient):
        def _season_from_dir_name(self, name):
            return ClientGuangya._season_from_dir_name(name)

        def _fs_files_all(self, parent_id, strict=False):
            return [{'id': 's1_existing', 'name': 'Season 1', 'is_dir': True}]

        def _share_files_list(self, token, parent_id=''):
            if parent_id == '':
                return [{'id': 'dir_s1', 'name': 'Season 1', 'is_dir': True}], ''
            return [
                {'id': '01', 'name': 'S01E01.mp4', 'is_dir': False},
                {'id': '02', 'name': 'S01E02.mp4', 'is_dir': False},
            ], ''

    client = SeasonClient([])
    bot_monitor._GUANGYA_RECHECK_TASKS.pop(LINK, None)
    asyncio.run(bot_monitor._guangya_transfer_recheck_loop(
        client, {}, LINK, '遮天 (2023)', 'base_cid',
        snapshot_ids={'01'}, delays=[0]))
    assert client.restored == [('s1_existing', ['02'])]
