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
        "group_order": ["默认分组"],
        "file_monitoring_tasks": [],
        "bot": {"token": ""},
        "filename_blacklist": [],
        "global_blacklist_keywords": [],
        "startup_tv_whitelist_scan_limit": 20,
    }
    data.update(overrides)
    return data


class TelegramConfigCenterTestCase(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()
        with self.client.session_transaction() as sess:
            sess["logged_in"] = True

    def test_config_page_streamlined_and_shows_orphan_groups(self):
        cfg = _base_config(
            group_order=["影视"],
            restricted_channels=[
                {
                    "channel_id": -1001,
                    "channel_name": "影视频道",
                    "group_name": "影视",
                    "monitor_types": ["video"],
                    "download_directory": "/downloads/tv",
                    "enabled": True,
                },
                {
                    "channel_id": -1002,
                    "channel_name": "孤儿频道",
                    "group_name": "未登记分组",
                    "monitor_types": ["text"],
                    "enabled": False,
                },
                {
                    "channel_id": -1003,
                    "channel_name": "无分组名频道",
                    "group_name": "",
                    "monitor_types": ["text"],
                    "enabled": True,
                },
            ],
        )
        with patch.object(app_module, "load_config", return_value=cfg), \
             patch.object(app_module, "get_monitor_status", return_value="运行中"):
            resp = self.client.get("/config")
        self.assertEqual(resp.status_code, 200)
        html = resp.get_data(as_text=True)

        # 已移除重复隐藏的扩展服务 / Bot / 光鸭区块及模态框
        self.assertNotIn('id="section-services"', html)
        self.assertNotIn('id="section-bot"', html)
        self.assertNotIn('id="settingsSectionModal"', html)
        self.assertNotIn("需同时勾选上方 TV 频道正则配置才生效", html)

        # 保留筛选栏、批量启停、扩展配置链接、双引号 data-entry
        self.assertIn('id="channelSearchInput"', html)
        self.assertIn('id="toggleAllGroupsBtn"', html)
        self.assertIn("批量启用", html)
        self.assertIn("批量暂停", html)
        self.assertIn("/extension_config", html)
        self.assertIn("/config/rules", html)
        self.assertIn('data-entry="', html)

        # 新增/编辑弹窗已精简：移除死字段/误导字段，收敛为 3 模式 + 2 可选折叠区
        self.assertNotIn('id="download_video"', html)
        self.assertNotIn('id="convert_hdhive"', html)
        self.assertNotIn('id="keep_video_message"', html)
        self.assertNotIn('id="forward_only_hint"', html)
        self.assertIn('id="channel_mode"', html)
        self.assertIn('data-channel-mode="forward"', html)
        self.assertIn('data-channel-mode="download"', html)
        self.assertIn('data-channel-mode="both"', html)
        self.assertIn("过滤规则", html)
        self.assertIn("网盘转存覆写", html)

        # 孤儿分组和空分组名频道全部可见
        self.assertIn("孤儿频道", html)
        self.assertIn("未登记分组", html)
        self.assertIn("无分组名频道", html)
        self.assertIn("默认分组", html)

    def test_add_edit_delete_restricted_does_not_kill_running_monitor(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            config_path = Path(tmpdir) / "config.json"
            config_path.write_text(json.dumps(_base_config()), encoding="utf-8")

            with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
                 patch.object(app_module, "get_monitor_status", return_value="运行中"), \
                 patch.object(app_module, "stop_monitor_process") as stop_mock, \
                 patch.object(app_module, "start_monitor_process") as start_mock:
                # 新增频道（中文逗号 + 换行分隔关键词 + 非法正则提示）
                r_add = self.client.post(
                    "/config",
                    data={
                        "action": "add_restricted",
                        "restricted_channel_id": "-100999",
                        "group_name": "测试组",
                        "channel_name": "测试频道",
                        "target_user_ids_restricted": "@a，@b\n@a",
                        "blacklist_keywords": "广告，[unclosed\n赌场",
                        "whitelist_keywords": "热剧,^S\\d+",
                        "monitor_types": "text",
                        "use_drama_library": "on",
                        "guangya_use_message_title_channel": "on",
                    },
                    follow_redirects=True,
                )
                self.assertEqual(r_add.status_code, 200)
                body_add = r_add.get_data(as_text=True)
                self.assertIn("正则语法有误", body_add)
                saved = json.loads(config_path.read_text(encoding="utf-8"))
                ch = saved["restricted_channels"][0]
                self.assertEqual(ch["target_user_ids"], ["@a", "@b"])
                self.assertEqual(ch["blacklist_keywords"], ["广告", "[unclosed", "赌场"])
                self.assertIn("测试组", saved["group_order"])
                stop_mock.assert_not_called()
                start_mock.assert_not_called()

                # 非法删除 ID 不报 500
                r_bad_del = self.client.post(
                    "/config",
                    data={"action": "delete_restricted", "restricted_channel_id": "abc"},
                )
                self.assertEqual(r_bad_del.status_code, 302)
                stop_mock.assert_not_called()

                # 删除最后一个频道 -> 停掉无任务的运行中监控
                r_del = self.client.post(
                    "/config",
                    data={"action": "delete_restricted", "restricted_channel_id": "-100999"},
                )
                self.assertEqual(r_del.status_code, 302)
                saved = json.loads(config_path.read_text(encoding="utf-8"))
                self.assertEqual(saved["restricted_channels"], [])
                stop_mock.assert_called_once()

    def test_bulk_actions_support_form_getlist_and_json_and_enable_pause_move(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            config_path = Path(tmpdir) / "config.json"
            config_path.write_text(
                json.dumps(
                    _base_config(
                        group_order=["旧分组"],
                        restricted_channels=[
                            {"channel_id": -1001, "group_name": "旧分组", "enabled": True},
                            {"channel_id": -1002, "group_name": "旧分组", "enabled": True},
                        ],
                    )
                ),
                encoding="utf-8",
            )
            with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
                 patch.object(app_module, "get_monitor_status", return_value="运行中"), \
                 patch.object(app_module, "stop_monitor_process") as stop_mock, \
                 patch.object(app_module, "start_monitor_process") as start_mock:
                # 1) repeated selected_ids + move -> 新建分组自动写入 group_order
                r_move = self.client.post(
                    "/config",
                    data={
                        "action": "bulk_manage_restricted",
                        "sub_action": "move",
                        "target_group": "新分组",
                        "selected_ids": ["-1001", "-1002"],
                    },
                )
                self.assertEqual(r_move.status_code, 302)
                saved = json.loads(config_path.read_text(encoding="utf-8"))
                self.assertIn("新分组", saved["group_order"])
                self.assertTrue(all(c["group_name"] == "新分组" for c in saved["restricted_channels"]))

                # 2) JSON 字符串 selected_ids + pause 全部暂停 -> 停止监控
                r_pause = self.client.post(
                    "/config",
                    data={
                        "action": "bulk_manage_restricted",
                        "sub_action": "pause",
                        "selected_ids": json.dumps([-1001, -1002]),
                    },
                )
                self.assertEqual(r_pause.status_code, 302)
                saved = json.loads(config_path.read_text(encoding="utf-8"))
                self.assertTrue(all(c["enabled"] is False for c in saved["restricted_channels"]))
                stop_mock.assert_called_once()

            # 3) 未启动状态批量启用 -> 自动拉起监控
            with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
                 patch.object(app_module, "get_monitor_status", return_value="未启动"), \
                 patch.object(app_module, "start_monitor_process") as start_mock:
                r_enable = self.client.post(
                    "/config",
                    data={
                        "action": "bulk_manage_restricted",
                        "sub_action": "enable",
                        "selected_ids": ["-1001"],
                    },
                )
                self.assertEqual(r_enable.status_code, 302)
                saved = json.loads(config_path.read_text(encoding="utf-8"))
                by_id = {c["channel_id"]: c for c in saved["restricted_channels"]}
                self.assertTrue(by_id[-1001]["enabled"])
                self.assertFalse(by_id[-1002]["enabled"])
                start_mock.assert_called_once()

    def test_startup_scan_limit_preserves_zero_and_rules_page_clean(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            config_path = Path(tmpdir) / "config.json"
            config_path.write_text(
                json.dumps(_base_config(startup_tv_whitelist_scan_limit=0)),
                encoding="utf-8",
            )
            with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
                 patch.object(app_module, "get_monitor_status", return_value="运行中"), \
                 patch.object(app_module, "stop_monitor_process") as stop_mock, \
                 patch.object(app_module, "start_monitor_process") as start_mock:
                # 空值提交不应将已配置的 0 回退为 20
                r_limit = self.client.post(
                    "/config",
                    data={"action": "update_monitor_settings", "startup_tv_whitelist_scan_limit": ""},
                )
                self.assertEqual(r_limit.status_code, 302)
                saved = json.loads(config_path.read_text(encoding="utf-8"))
                self.assertEqual(saved["startup_tv_whitelist_scan_limit"], 0)
                stop_mock.assert_called_once()
                start_mock.assert_called_once()

            with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
                 patch.object(app_module, "get_monitor_status", return_value="运行中"), \
                 patch.object(app_module, "stop_monitor_process") as stop_mock:
                # /config/rules 无重复日志按钮
                r_get = self.client.get("/config/rules")
                self.assertEqual(r_get.status_code, 200)
                rules_html = r_get.get_data(as_text=True)
                self.assertEqual(rules_html.count("bi-journal-text"), 1)
                self.assertEqual(rules_html.count(">日志<"), 1)

                # 保存多行/中文逗号规则且不杀监控进程
                r_post = self.client.post(
                    "/config/rules",
                    data={
                        "action": "update_global_blacklist",
                        "global_blacklist_keywords": "垃圾，广告\n[broken\n垃圾",
                    },
                    follow_redirects=True,
                )
                self.assertEqual(r_post.status_code, 200)
                self.assertIn("正则语法有误", r_post.get_data(as_text=True))
                saved = json.loads(config_path.read_text(encoding="utf-8"))
                self.assertEqual(saved["global_blacklist_keywords"], ["垃圾", "广告", "[broken"])
                stop_mock.assert_not_called()

    def test_reorder_groups_preserves_missing_channel_groups(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            config_path = Path(tmpdir) / "config.json"
            config_path.write_text(
                json.dumps(
                    _base_config(
                        group_order=["A", "B"],
                        restricted_channels=[
                            {"channel_id": -1001, "group_name": "A"},
                            {"channel_id": -1002, "group_name": "B"},
                        ],
                    )
                ),
                encoding="utf-8",
            )
            with patch.object(app_module, "CONFIG_FILE", str(config_path)):
                resp = self.client.post(
                    "/config",
                    data={"action": "reorder_groups", "group_order": json.dumps(["A"])},
                )
            self.assertEqual(resp.status_code, 200)
            saved = json.loads(config_path.read_text(encoding="utf-8"))
            self.assertEqual(saved["group_order"], ["A", "B"])

    def test_channel_mode_forward_download_both_and_legacy_cleanup(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            config_path = Path(tmpdir) / "config.json"
            dl_dir = Path(tmpdir) / "downloads"
            dl_dir.mkdir()
            config_path.write_text(
                json.dumps(
                    _base_config(
                        restricted_channels=[
                            {
                                "channel_id": -100500,
                                "group_name": "旧组",
                                "download_video": True,
                                "convert_hdhive": True,
                                "keep_video_message": True,
                                "target_user_ids": ["@old"],
                                "monitor_types": ["text"],
                            }
                        ]
                    )
                ),
                encoding="utf-8",
            )
            with patch.object(app_module, "CONFIG_FILE", str(config_path)), \
                 patch.object(app_module, "get_monitor_status", return_value="未启动"):
                # 1) forward 模式漏填目标 ID -> 拦截且不入库
                r_missing = self.client.post(
                    "/config",
                    data={
                        "action": "add_restricted",
                        "channel_mode": "forward",
                        "restricted_channel_id": "-100601",
                        "forward_scope": "all",
                    },
                    follow_redirects=True,
                )
                self.assertIn("转发目标 ID", r_missing.get_data(as_text=True))

                # 2) forward 模式全类型转发（自动清掉多余 download_directory）
                self.client.post(
                    "/config",
                    data={
                        "action": "add_restricted",
                        "channel_mode": "forward",
                        "restricted_channel_id": "-100601",
                        "target_user_ids_restricted": "@bot",
                        "download_directory": str(dl_dir),
                        "forward_scope": "all",
                    },
                )

                # 3) forward 模式细选仅文本
                self.client.post(
                    "/config",
                    data={
                        "action": "add_restricted",
                        "channel_mode": "forward",
                        "restricted_channel_id": "-100602",
                        "target_user_ids_restricted": "@bot",
                        "monitor_types": ["text"],
                    },
                )

                # 4) download 模式 -> 关闭转发，清空目标，校验目录存在
                self.client.post(
                    "/config",
                    data={
                        "action": "add_restricted",
                        "channel_mode": "download",
                        "restricted_channel_id": "-100603",
                        "download_directory": str(dl_dir),
                        "target_user_ids_restricted": "@should_clear",
                        "monitor_types": ["video"],
                    },
                )

                # 5) both 模式 -> 同时保存目录和转发目标
                self.client.post(
                    "/config",
                    data={
                        "action": "add_restricted",
                        "channel_mode": "both",
                        "restricted_channel_id": "-100604",
                        "download_directory": str(dl_dir),
                        "target_user_ids_restricted": "@bot2",
                        "monitor_types": ["video", "photo"],
                    },
                )

                # 6) 编辑旧频道 -> 清理 download_video 死字段，保留 convert_hdhive 原值
                self.client.post(
                    "/config",
                    data={
                        "action": "add_restricted",
                        "old_restricted_channel_id": "-100500",
                        "restricted_channel_id": "-100500",
                        "channel_mode": "forward",
                        "target_user_ids_restricted": "@new",
                        "monitor_types": ["text"],
                    },
                )

            saved = json.loads(config_path.read_text(encoding="utf-8"))
            by_id = {c["channel_id"]: c for c in saved["restricted_channels"]}

            c601 = by_id[-100601]
            self.assertTrue(c601["keep_video_message"])
            self.assertTrue(c601["forward_only"])
            self.assertEqual(c601["monitor_types"], ["all"])
            self.assertEqual(c601["download_directory"], "")
            self.assertNotIn("download_video", c601)

            c602 = by_id[-100602]
            self.assertTrue(c602["keep_video_message"])
            self.assertFalse(c602["forward_only"])
            self.assertEqual(c602["monitor_types"], ["text"])

            c603 = by_id[-100603]
            self.assertFalse(c603["keep_video_message"])
            self.assertFalse(c603["force_forward_all"])
            self.assertFalse(c603["forward_only"])
            self.assertEqual(c603["target_user_ids"], [])
            self.assertEqual(c603["download_directory"], str(dl_dir))
            self.assertNotIn("download_video", c603)

            c604 = by_id[-100604]
            self.assertTrue(c604["keep_video_message"])
            self.assertFalse(c604["forward_only"])
            self.assertEqual(c604["target_user_ids"], ["@bot2"])
            self.assertEqual(c604["download_directory"], str(dl_dir))
            self.assertEqual(c604["monitor_types"], ["video", "photo"])

            c500 = by_id[-100500]
            self.assertNotIn("download_video", c500)
            self.assertIs(c500["convert_hdhive"], True)
            self.assertEqual(c500["target_user_ids"], ["@new"])


if __name__ == "__main__":
    unittest.main()
