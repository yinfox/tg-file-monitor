import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import app.app as app_module


def _base_config(**overrides):
    data = {
        "telegram": {"api_id": 1, "api_hash": "hash", "session_name": "telegram_monitor"},
        "channels_to_forward": [],
        "restricted_channels": [],
        "file_monitoring_tasks": [],
        "bot": {"token": ""},
    }
    data.update(overrides)
    return data


class ExtensionConfigCenterTestCase(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()
        with self.client.session_transaction() as sess:
            sess["logged_in"] = True

    def test_page_renders_without_allowed_browse_path_and_has_sentinels(self):
        cfg = _base_config()
        with patch.object(app_module, "load_config", return_value=cfg):
            resp = self.client.get("/extension_config")
        self.assertEqual(resp.status_code, 200)
        html = resp.get_data(as_text=True)
        self.assertIn('id="extensionSearchInput"', html)
        self.assertIn('name="huangguo_short_drama_emby_compare_present"', html)
        self.assertIn('name="self_service_open_api_no_site_fallback_present"', html)
        self.assertIn("副账号与目录别名", html)
        self.assertIn("定时清理与番号自动改名", html)
        self.assertIn("秒传 JSON 批量导入", html)
        self.assertIn("下载队列告警与自动降速", html)

    def test_monitor_scan_limit_and_jav_min_age_preserve_zero(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg_path = Path(tmpdir) / "config.json"
            cfg_path.write_text(
                json.dumps(
                    _base_config(
                        startup_tv_whitelist_scan_limit=0,
                        **{"115_jav_rename_min_age_seconds": 0},
                    )
                ),
                encoding="utf-8",
            )
            with patch.object(app_module, "CONFIG_FILE", str(cfg_path)), \
                 patch.object(app_module, "get_monitor_status", return_value="未启动"), \
                 patch.object(app_module, "get_file_monitor_status", return_value="未启动"):
                r1 = self.client.post(
                    "/extension_config",
                    data={"action": "update_monitor_settings", "startup_tv_whitelist_scan_limit": ""},
                )
                r2 = self.client.post(
                    "/extension_config",
                    data={"action": "update_115", "jav_rename_115_min_age_seconds": ""},
                )
            self.assertEqual(r1.status_code, 302)
            self.assertEqual(r2.status_code, 302)
            saved = json.loads(cfg_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["startup_tv_whitelist_scan_limit"], 0)
            self.assertEqual(saved["115_jav_rename_min_age_seconds"], 0)

    def test_rename_local_empty_dir_rejected(self):
        r_prev = self.client.post(
            "/extension_config",
            data={"action": "rename_local_preview", "rename_directory": "   "},
        )
        self.assertEqual(r_prev.status_code, 400)
        self.assertFalse(r_prev.get_json()["success"])

        r_apply = self.client.post(
            "/extension_config",
            data={"action": "rename_local_files", "rename_directory": ""},
            follow_redirects=True,
        )
        self.assertEqual(r_apply.status_code, 200)
        self.assertIn("请先选择或填写本地目录", r_apply.get_data(as_text=True))

    def test_checkbox_sentinels_allow_turning_off_huangguo_and_self_service_flags(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg_path = Path(tmpdir) / "config.json"
            cfg_path.write_text(
                json.dumps(
                    _base_config(
                        self_service_open_api_no_site_fallback=True,
                        huangguo_short_drama={"emby_compare_enabled": True},
                    )
                ),
                encoding="utf-8",
            )
            with patch.object(app_module, "CONFIG_FILE", str(cfg_path)), \
                 patch.object(app_module, "_ensure_huangguo_short_drama_scheduler_started"):
                # 不带哨兵且不带复选框 -> 保留原值 True
                self.client.post(
                    "/extension_config",
                    data={"action": "update_huangguo_short_drama"},
                )
                saved = json.loads(cfg_path.read_text(encoding="utf-8"))
                self.assertIs(saved["huangguo_short_drama"]["emby_compare_enabled"], True)

                # 带哨兵且不勾选 -> 成功关闭为 False
                self.client.post(
                    "/extension_config",
                    data={
                        "action": "update_huangguo_short_drama",
                        "huangguo_short_drama_emby_compare_present": "1",
                    },
                )
                self.client.post(
                    "/extension_config",
                    data={
                        "action": "update_self_service",
                        "self_service_open_api_no_site_fallback_present": "1",
                    },
                )
            saved = json.loads(cfg_path.read_text(encoding="utf-8"))
            self.assertIs(saved["huangguo_short_drama"]["emby_compare_enabled"], False)
            self.assertIs(saved["self_service_open_api_no_site_fallback"], False)

    def test_proxy_risk_and_115_process_lifecycle(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg_path = Path(tmpdir) / "config.json"
            cfg_path.write_text(json.dumps(_base_config()), encoding="utf-8")

            # 1) telegram 代理变更 -> 重启 telegram 与运行中的 bot 监控
            with patch.object(app_module, "CONFIG_FILE", str(cfg_path)), \
                 patch.object(app_module, "get_monitor_status", return_value="运行中"), \
                 patch.object(app_module, "get_bot_monitor_status", return_value="运行中"), \
                 patch.object(app_module, "stop_monitor_process") as tg_stop, \
                 patch.object(app_module, "start_monitor_process") as tg_start, \
                 patch.object(app_module, "stop_bot_monitor_process") as bot_stop, \
                 patch.object(app_module, "start_bot_monitor_process") as bot_start:
                self.client.post(
                    "/extension_config",
                    data={
                        "action": "update_proxy",
                        "proxy_scope": "telegram",
                        "proxy_addr": "127.0.0.1",
                        "proxy_port": "7890",
                    },
                )
                tg_stop.assert_called_once()
                tg_start.assert_called_once()
                bot_stop.assert_called_once()
                bot_start.assert_called_once()

            # 2) service 代理变更 -> 不重启 telegram 监控
            with patch.object(app_module, "CONFIG_FILE", str(cfg_path)), \
                 patch.object(app_module, "get_monitor_status", return_value="运行中"), \
                 patch.object(app_module, "stop_monitor_process") as tg_stop:
                self.client.post(
                    "/extension_config",
                    data={"action": "clear_proxy", "proxy_scope": "service"},
                )
                tg_stop.assert_not_called()

            # 3) 下载风控变更 -> 不重启 file_monitor
            with patch.object(app_module, "CONFIG_FILE", str(cfg_path)), \
                 patch.object(app_module, "get_file_monitor_status", return_value="运行中"), \
                 patch.object(app_module, "stop_file_monitor_process") as fm_stop:
                self.client.post(
                    "/extension_config",
                    data={"action": "update_download_risk_control", "risk_enabled": "on"},
                )
                fm_stop.assert_not_called()

            # 4) file_monitor 未启动但开启 115 定时清理 -> 自动拉起 file_monitor
            with patch.object(app_module, "CONFIG_FILE", str(cfg_path)), \
                 patch.object(app_module, "get_file_monitor_status", return_value="未启动"), \
                 patch.object(app_module, "start_file_monitor_process") as fm_start:
                self.client.post(
                    "/extension_config",
                    data={
                        "action": "update_115",
                        "auto_cleanup_115_enabled": "on",
                        "auto_cleanup_115_cid": "123456",
                    },
                )
                fm_start.assert_called_once()


if __name__ == "__main__":
    unittest.main()
