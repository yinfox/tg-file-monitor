import datetime
import pathlib
import unittest
from unittest.mock import patch

import app.app as app_module
from app.app import (
    _build_activity_series,
    _build_dashboard_activity_trends,
    _build_log_insights,
    _parse_log_line,
    _parse_log_ts,
    app,
)


class HomeActivityTrendTestCase(unittest.TestCase):
    @staticmethod
    def _log_line(timestamp, message="activity", *, ansi=False):
        formatted = datetime.datetime.fromtimestamp(timestamp).strftime("%Y-%m-%d %H:%M:%S")
        line = f"[{formatted}] [INFO] {message}"
        return f"\x1b[96m{line}\x1b[0m" if ansi else line

    def test_real_log_timestamps_are_bucketed_and_combined(self):
        now_ts = datetime.datetime(2026, 7, 17, 12, 0, 0).timestamp()
        start_ts = now_ts - 600
        sources = {
            "telegram": [
                self._log_line(start_ts + 1, "成功发送/转发消息 ch=-1001 msg=11 target=1。"),
                self._log_line(start_ts + 121, "成功发送/转发消息 ch=-1001 msg=12 target=1。"),
            ],
            "file": [self._log_line(start_ts + 241, "file sync", ansi=True)],
            "bot": [
                self._log_line(start_ts - 1, "too old"),
                self._log_line(now_ts + 1, "future"),
            ],
            "drama": [self._log_line(now_ts, "[DRAMA] 执行结束 exit=0 trigger=auto mode=写入")],
        }

        trends = _build_dashboard_activity_trends(
            sources,
            window_seconds=600,
            now_ts=now_ts,
            bucket_count=5,
        )

        self.assertEqual(trends["telegram"]["values"], [1, 1, 0, 0, 0])
        self.assertEqual(trends["file"]["values"], [0, 0, 1, 0, 0])
        self.assertEqual(trends["bot"]["values"], [0, 0, 0, 0, 0])
        self.assertEqual(trends["drama"]["values"], [0, 0, 0, 0, 1])
        self.assertEqual(trends["combined"]["values"], [1, 1, 1, 0, 1])
        self.assertEqual(trends["combined"]["total"], 4)
        self.assertEqual(trends["window_label"], "近 10 分钟")
        self.assertEqual(trends["drama"]["window_label"], "近 24 小时")

    def test_telegram_curve_ignores_heartbeat_and_deduplicates_targets(self):
        now_ts = datetime.datetime(2026, 7, 17, 12, 0, 0).timestamp()
        start_ts = now_ts - 300
        trends = _build_dashboard_activity_trends(
            {
                "telegram": [
                    self._log_line(start_ts + 10, "Telegram 心跳保活成功，间隔 30 秒"),
                    self._log_line(start_ts + 20, "监控运行中... 当前关注 2 个频道。"),
                    self._log_line(start_ts + 30, "成功发送/转发消息 ch=-1001 msg=99 target=1。"),
                    self._log_line(start_ts + 31, "成功发送/转发消息 ch=-1001 msg=99 target=2。"),
                    self._log_line(start_ts + 90, "成功发送/转发消息到 3。"),
                ],
            },
            window_seconds=300,
            now_ts=now_ts,
            bucket_count=5,
        )

        self.assertEqual(trends["telegram"]["total"], 2)
        self.assertEqual(trends["combined"]["total"], 2)

    def test_python_logger_format_with_milliseconds_populates_bot_curve(self):
        now = datetime.datetime(2026, 7, 18, 1, 5, 0)
        line = (
            "ERROR: 2026-07-18 01:03:23,655 - downloader_module - INFO - "
            "Received URL from 123: https://example.com/video"
        )

        timestamp, level, message = _parse_log_line(line)
        self.assertEqual(timestamp, "2026-07-18 01:03:23,655")
        self.assertEqual(level, "INFO")
        self.assertIn("Received URL", message)
        self.assertIsNotNone(_parse_log_ts(timestamp))

        trends = _build_dashboard_activity_trends(
            {"bot": [line]},
            window_seconds=300,
            now_ts=now.timestamp(),
            bucket_count=5,
        )
        self.assertEqual(trends["bot"]["total"], 1)
        self.assertTrue(trends["bot"]["has_data"])

    def test_stderr_transport_prefix_does_not_turn_bot_info_into_error(self):
        healthy_line = (
            "ERROR: 2026-07-18 01:03:23,655 - downloader_module - INFO - "
            "消息发送队列轮询已启动。"
        )
        real_error = (
            "ERROR: 2026-07-18 01:04:23,655 - downloader_module - ERROR - "
            "发送消息失败"
        )

        healthy = _build_log_insights([healthy_line])
        failed = _build_log_insights([healthy_line, real_error])

        self.assertEqual(healthy["error_count"], 0)
        self.assertEqual(healthy["last_error"]["message"], "")
        self.assertEqual(failed["error_count"], 1)
        self.assertEqual(failed["last_error"]["message"], "发送消息失败")

    def test_bot_curve_only_counts_processed_messages(self):
        now_ts = datetime.datetime(2026, 7, 18, 1, 5, 0).timestamp()
        lines = [
            "ERROR: 2026-07-18 01:02:00,000 - downloader_module - INFO - Bot is running...",
            "ERROR: 2026-07-18 01:03:00,000 - downloader_module - INFO - Bot处理消息 sender=10 msg=101",
            "ERROR: 2026-07-18 01:03:01,000 - downloader_module - INFO - Bot处理消息 sender=10 msg=101",
            "ERROR: 2026-07-18 01:04:00,000 - downloader_module - INFO - Received URL from 20: https://example.com",
        ]

        trends = _build_dashboard_activity_trends(
            {"bot": lines},
            window_seconds=300,
            now_ts=now_ts,
            bucket_count=5,
        )

        self.assertEqual(trends["bot"]["total"], 1)
        self.assertEqual(trends["combined"]["total"], 1)

        legacy = _build_dashboard_activity_trends(
            {"bot": [lines[-1]]},
            window_seconds=300,
            now_ts=now_ts,
            bucket_count=5,
        )
        self.assertEqual(legacy["bot"]["total"], 1)

    def test_drama_curve_uses_24_hour_window_and_counts_completed_runs_only(self):
        now_ts = datetime.datetime(2026, 7, 18, 12, 0, 0).timestamp()
        lines = [
            self._log_line(now_ts - 3600, "[DRAMA] 开始执行 trigger=auto"),
            self._log_line(now_ts - 3590, "[DRAMA][OUT] 数据源: calendar"),
            self._log_line(now_ts - 3580, "[DRAMA] 执行结束 exit=0 trigger=auto mode=写入"),
            self._log_line(now_ts - 6 * 3600, "[DRAMA] 执行结束 exit=1 trigger=auto mode=写入"),
        ]

        trends = _build_dashboard_activity_trends(
            {"drama": lines},
            window_seconds=300,
            now_ts=now_ts,
            bucket_count=12,
        )

        self.assertEqual(trends["drama"]["total"], 2)
        self.assertEqual(trends["drama"]["window_label"], "近 24 小时")

    def test_empty_input_is_an_explicit_flat_no_data_series(self):
        trends = _build_dashboard_activity_trends(
            {"telegram": [], "file": [], "bot": [], "drama": []},
            window_seconds=300,
            now_ts=1_800_000_000,
        )

        self.assertFalse(trends["combined"]["has_data"])
        self.assertEqual(trends["combined"]["total"], 0)
        self.assertEqual(trends["combined"]["values"], [0] * 12)
        y_values = {point.split(",")[1] for point in trends["combined"]["points"].split()}
        self.assertEqual(len(y_values), 1)

    def test_bucket_count_is_bounded_and_invalid_values_fall_back(self):
        defaulted = _build_dashboard_activity_trends(
            {"telegram": []},
            window_seconds=300,
            now_ts=1_800_000_000,
            bucket_count="invalid",
        )
        bounded = _build_activity_series(
            [],
            start_ts=0,
            end_ts=60,
            bucket_count=1000,
        )

        self.assertEqual(len(defaulted["combined"]["values"]), 12)
        self.assertEqual(len(bounded["values"]), 48)

    def test_homepage_renders_dynamic_real_activity_polylines(self):
        series = {
            "values": [1, 2],
            "total": 3,
            "peak": 2,
            "has_data": True,
            "points": "0,40 280,4",
            "area_points": "0,44 0,40 280,4 280,44",
        }
        combined = {
            **series,
            "points": "0,82 330,8",
            "area_points": "0,90 0,82 330,8 330,90",
        }
        trends = {
            "telegram": series,
            "file": series,
            "bot": series,
            "drama": series,
            "combined": combined,
            "window_label": "近 5 分钟",
        }
        client = app.test_client()
        with client.session_transaction() as session:
            session["logged_in"] = True

        with patch("app.app._build_dashboard_activity_trends", return_value=trends), \
             patch("app.app._ensure_emby_gap_fill_scheduler_started"):
            response = client.get("/", follow_redirects=False)

        body = response.get_data(as_text=True)
        self.assertEqual(response.status_code, 200)
        self.assertIn("服务活动趋势", body)
        self.assertIn("近 5 分钟 · 3 条", body)
        self.assertIn('<polyline points="0,82 330,8"', body)
        self.assertIn('<polyline points="0,40 280,4"', body)
        self.assertIn("消息转发趋势", body)
        self.assertIn("Bot 消息处理趋势", body)
        self.assertIn("调度执行趋势", body)
        self.assertNotIn("服务负载趋势", body)
        self.assertNotIn(">实时<", body)

    def test_template_contains_no_legacy_fixed_curve_paths(self):
        template = pathlib.Path(app_module.__file__).parent / "templates" / "index.html"
        source = template.read_text(encoding="utf-8")

        self.assertIn("<polyline", source)
        self.assertNotIn("M0 72 C27 67 39 55", source)
        self.assertNotIn("M0 38 C28 37 39 20", source)

    def test_smooth_curve_and_bars_render_on_homepage(self):
        now_ts = datetime.datetime(2026, 7, 18, 12, 0, 0).timestamp()
        trends = _build_dashboard_activity_trends(
            {
                "telegram": [
                    self._log_line(now_ts - 250, "成功发送/转发消息 ch=-1001 msg=1 target=1。"),
                    self._log_line(now_ts - 100, "成功发送/转发消息 ch=-1001 msg=2 target=1。"),
                    self._log_line(now_ts - 90, "成功发送/转发消息 ch=-1001 msg=3 target=1。"),
                ],
                "drama": [
                    self._log_line(now_ts - 120, "[DRAMA] 执行结束 exit=0 trigger=auto mode=写入"),
                ],
            },
            window_seconds=300,
            now_ts=now_ts,
            bucket_count=12,
        )
        self.assertTrue(trends["combined"]["smooth_path"].startswith("M"))
        self.assertIn(" C", trends["combined"]["smooth_path"])
        self.assertEqual(len(trends["telegram"]["bars"]), 12)
        self.assertEqual(sum(1 for b in trends["telegram"]["bars"] if b["p"]), 1)
        self.assertEqual(max(b["h"] for b in trends["telegram"]["bars"]), 100)

        client = app.test_client()
        with client.session_transaction() as session:
            session["logged_in"] = True
        with patch("app.app._build_dashboard_activity_trends", return_value=trends), \
             patch("app.app._ensure_emby_gap_fill_scheduler_started"):
            response = client.get("/", follow_redirects=False)
        body = response.get_data(as_text=True)
        self.assertEqual(response.status_code, 200)
        self.assertIn("hero-trend-line", body)
        self.assertIn("hero-trend-dot", body)
        self.assertIn('class="sc-bars"', body)
        self.assertIn("3 条 · 峰 2", body)
        self.assertIn("1 次 · 峰 1", body)
        self.assertNotIn(">实时<", body)


if __name__ == "__main__":
    unittest.main()
