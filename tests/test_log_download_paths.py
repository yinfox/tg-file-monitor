"""日志下载端点必须使用绝对路径。

背景：Flask 的 ``send_file()`` 会把相对路径按 ``app.root_path``（即 <repo>/app）
重新拼接，而进程写日志时用的是 cwd（<repo>）。两者不一致时日志文件明明存在，
下载却抛 ``FileNotFoundError`` → HTTP 500。因此所有日志路径常量都必须是绝对路径。
"""
import os

import pytest

import app.app as app_module


LOG_PATH_CONSTANTS = (
    'DRAMA_CALENDAR_LOG_FILE',
    'EMBY_GAP_FILL_LOG_FILE',
    'EMBY_MANAGE_LOG_FILE',
    'HDHIVE_RELAY_BRIDGE_LOG_FILE',
    'TRANSFER_LOG_FILE',
    'AVDB_LOG_FILE',
    'HUANGGUO_SHORT_DRAMA_LOG_FILE',
    'SELF_SERVICE_LOG_FILE',
)


def test_config_dir_is_absolute():
    assert os.path.isabs(app_module.CONFIG_DIR)
    assert os.path.isabs(app_module.LOG_DIR)


@pytest.mark.parametrize('constant', LOG_PATH_CONSTANTS)
def test_log_file_constants_are_absolute(constant):
    value = getattr(app_module, constant)
    assert os.path.isabs(value), (
        f'{constant} 必须是绝对路径；相对路径会被 Flask send_file 按 app.root_path '
        '重新拼接，导致日志下载返回 500'
    )


@pytest.mark.parametrize(
    'endpoint, constant, filename',
    (
        ('/download_drama_calendar_log', 'DRAMA_CALENDAR_LOG_FILE', 'drama_calendar.log'),
        ('/download_emby_manage_log', 'EMBY_MANAGE_LOG_FILE', 'emby_manage.log'),
        ('/download_relay_bridge_log', 'HDHIVE_RELAY_BRIDGE_LOG_FILE', 'hdhive_relay_bridge.log'),
        ('/download_huangguo_short_drama_log', 'HUANGGUO_SHORT_DRAMA_LOG_FILE', 'huangguo_short_drama.log'),
    ),
)
def test_download_log_endpoint_serves_file(tmp_path, monkeypatch, endpoint, constant, filename):
    """日志文件存在时必须作为附件下载成功，而不是 500。"""
    log_dir = tmp_path / 'logs'
    log_dir.mkdir()
    log_file = log_dir / filename
    log_file.write_text('line-1\n', encoding='utf-8')

    monkeypatch.setattr(app_module, 'LOG_DIR', str(log_dir))
    monkeypatch.setattr(app_module, constant, str(log_file))

    app_module.app.config['TESTING'] = True
    client = app_module.app.test_client()
    with client.session_transaction() as session:
        session['logged_in'] = True

    response = client.get(endpoint)

    assert response.status_code == 200
    assert 'attachment' in response.headers.get('Content-Disposition', '')
    assert response.data == b'line-1\n'
