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


class FileConfigCenterTestCase(unittest.TestCase):
    def setUp(self):
        self.client = app_module.app.test_client()
        with self.client.session_transaction() as sess:
            sess["logged_in"] = True

    def test_file_config_and_global_pages_streamlined(self):
        cfg = _base_config(
            file_monitoring_tasks=[
                {
                    "source_dir": "/src/a",
                    "destination_dir": "/dst/a",
                    "action": "copy",
                    "stable_time": 10,
                    "dir_stable_time": 30,
                    "handle_duplicate": "rename",
                    "enabled": True,
                }
            ]
        )
        with patch.object(app_module, "load_config", return_value=cfg), \
             patch.object(app_module, "get_file_monitor_status", return_value="运行中"):
            r_main = self.client.get("/file_config")
            r_global = self.client.get("/file_config/global")

        self.assertEqual(r_main.status_code, 200)
        html_main = r_main.get_data(as_text=True)
        self.assertNotIn('id="section-global"', html_main)
        self.assertNotIn('id="section-storage"', html_main)
        self.assertNotIn('id="section-risk"', html_main)
        self.assertNotIn('id="fileSectionModal"', html_main)
        self.assertIn("pages/file_config.js", html_main)
        self.assertIn('id="fileTaskSearchInput"', html_main)
        self.assertIn('id="file115Fold"', html_main)
        self.assertIn('id="fileOrganizeFold"', html_main)
        self.assertIn('id="fileTimingFold"', html_main)
        self.assertIn('data-task="', html_main)
        self.assertIn("/extension_config#section-storage", html_main)

        self.assertEqual(r_global.status_code, 200)
        html_global = r_global.get_data(as_text=True)
        self.assertIn('name="file_monitor_local_workers"', html_global)
        self.assertIn("pages/file_global.js", html_global)
        self.assertIn("任务列表", html_global)

    def test_same_source_multi_dest_edit_toggle_delete_are_scoped(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            src = base / "src"
            dst_a = base / "dst_a"
            dst_b = base / "dst_b"
            src.mkdir()
            dst_a.mkdir()
            dst_b.mkdir()
            cfg_path = base / "config.json"
            cfg_path.write_text(json.dumps(_base_config()), encoding="utf-8")

            with patch.object(app_module, "CONFIG_FILE", str(cfg_path)), \
                 patch.object(app_module, "get_file_monitor_status", return_value="未启动"), \
                 patch.object(app_module, "start_file_monitor_process") as start_mock, \
                 patch.object(app_module, "_restart_file_monitor_after_config_change") as restart_mock:
                # 新增同源双目标任务（第二个指定副账号）
                self.client.post("/file_config", data={
                    "action": "add",
                    "source_dir": str(src),
                    "destination_dir": str(dst_a),
                    "action_type": "copy",
                    "handle_duplicate": "rename",
                    "stable_time": "10",
                    "dir_stable_time": "30",
                    "mid_copy_check_interval": "30",
                    "mid_copy_chunk_size_mb": "8",
                })
                self.client.post("/file_config", data={
                    "action": "add",
                    "source_dir": str(src),
                    "destination_dir": str(dst_b),
                    "action_type": "move",
                    "handle_duplicate": "skip",
                    "stable_time": "15",
                    "dir_stable_time": "40",
                    "mid_copy_check_interval": "30",
                    "mid_copy_chunk_size_mb": "8",
                    "source_115_account": "secondary",
                    "target_115_account": "secondary",
                })
                saved = json.loads(cfg_path.read_text(encoding="utf-8"))
                self.assertEqual(len(saved["file_monitoring_tasks"]), 2)
                self.assertEqual(saved["file_monitoring_tasks"][1]["source_115_account"], "secondary")
                self.assertEqual(saved["file_monitoring_tasks"][1]["target_115_account"], "secondary")

                # 注入遗留前缀/后缀，确认编辑第 2 个任务不会覆盖第 1 个且保留遗留字段
                saved["file_monitoring_tasks"][1]["sync_name_prefix"] = "PRE_"
                saved["file_monitoring_tasks"][1]["sync_name_suffix"] = "_SUF"
                cfg_path.write_text(json.dumps(saved), encoding="utf-8")

                self.client.post("/file_config", data={
                    "action": "add",
                    "old_source_dir": str(src),
                    "old_destination_dir": str(dst_b),
                    "old_action": "move",
                    "source_dir": str(src),
                    "destination_dir": str(dst_b),
                    "action_type": "move",
                    "handle_duplicate": "overwrite",
                    "stable_time": "20",
                    "dir_stable_time": "40",
                    "mid_copy_check_interval": "30",
                    "mid_copy_chunk_size_mb": "8",
                    "source_115_account": "secondary",
                    "target_115_account": "secondary",
                })
                saved = json.loads(cfg_path.read_text(encoding="utf-8"))
                t0, t1 = saved["file_monitoring_tasks"]
                self.assertEqual(t0["handle_duplicate"], "rename")
                self.assertEqual(t1["handle_duplicate"], "overwrite")
                self.assertEqual(t1["stable_time"], 20)
                self.assertEqual(t1["sync_name_prefix"], "PRE_")
                self.assertEqual(t1["sync_name_suffix"], "_SUF")

                # 暂停第 2 个任务 -> 第 1 个仍保持启用
                self.client.post("/file_config", data={
                    "action": "toggle_task",
                    "source_dir": str(src),
                    "destination_dir": str(dst_b),
                    "task_action": "move",
                })
                saved = json.loads(cfg_path.read_text(encoding="utf-8"))
                self.assertTrue(saved["file_monitoring_tasks"][0]["enabled"])
                self.assertFalse(saved["file_monitoring_tasks"][1]["enabled"])

                # 从“未启动”启用第 2 个任务 -> 仅调用 start，不调用 restart
                start_mock.reset_mock()
                restart_mock.reset_mock()
                self.client.post("/file_config", data={
                    "action": "toggle_task",
                    "source_dir": str(src),
                    "destination_dir": str(dst_b),
                    "task_action": "move",
                })
                start_mock.assert_called_once()
                restart_mock.assert_not_called()

                # 精确删除第 2 个任务 -> 保留第 1 个
                self.client.post("/file_config", data={
                    "action": "delete",
                    "source_dir": str(src),
                    "destination_dir": str(dst_b),
                    "task_action": "move",
                })
                saved = json.loads(cfg_path.read_text(encoding="utf-8"))
                self.assertEqual(len(saved["file_monitoring_tasks"]), 1)
                self.assertEqual(saved["file_monitoring_tasks"][0]["destination_dir"], str(dst_a))

    def test_validation_guards_and_global_local_workers(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            base = Path(tmpdir)
            browse_root = base / "browse"
            browse_root.mkdir()
            cfg_path = base / "config.json"
            cfg_path.write_text(json.dumps(_base_config()), encoding="utf-8")

            with patch.object(app_module, "CONFIG_FILE", str(cfg_path)), \
                 patch.object(app_module, "get_file_monitor_status", return_value="未启动"):
                # 空路径拒绝
                r_empty = self.client.post("/file_config", data={
                    "action": "add",
                    "source_dir": "",
                    "destination_dir": "",
                }, follow_redirects=True)
                self.assertIn("不能为空", r_empty.get_data(as_text=True))

                # stable_time=0 拒绝
                r_zero = self.client.post("/file_config", data={
                    "action": "add",
                    "source_dir": str(browse_root),
                    "destination_dir": str(base / "dst"),
                    "action_type": "copy",
                    "handle_duplicate": "rename",
                    "stable_time": "0",
                    "dir_stable_time": "30",
                    "mid_copy_check_interval": "30",
                    "mid_copy_chunk_size_mb": "8",
                }, follow_redirects=True)
                self.assertIn("大于等于 1", r_zero.get_data(as_text=True))

                # 缺参数删除不报 500
                r_del = self.client.post("/file_config", data={"action": "delete"})
                self.assertEqual(r_del.status_code, 302)

                saved = json.loads(cfg_path.read_text(encoding="utf-8"))
                self.assertEqual(saved["file_monitoring_tasks"], [])

                # /file_config/global 保存 file_monitor_local_workers
                r_global = self.client.post("/file_config/global", data={
                    "action": "update_global",
                    "allowed_browse_path": str(browse_root),
                    "file_monitor_max_workers": "5",
                    "file_monitor_local_workers": "3",
                    "file_monitor_rar_max_workers": "2",
                })
                self.assertEqual(r_global.status_code, 302)
                saved = json.loads(cfg_path.read_text(encoding="utf-8"))
                self.assertEqual(saved["file_monitor_max_workers"], 5)
                self.assertEqual(saved["file_monitor_local_workers"], 3)
                self.assertEqual(saved["file_monitor_rar_max_workers"], 2)


if __name__ == "__main__":
    unittest.main()
