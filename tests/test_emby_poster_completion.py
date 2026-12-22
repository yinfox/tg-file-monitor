import os
import base64
import io
import tempfile
import time
import unittest
from unittest.mock import patch

import app.app as app_module


class _FakeResponse:
    def __init__(self, status_code=200, text="", content=b""):
        self.status_code = status_code
        self.text = text
        self.content = content


class _FakeCompletedProcess:
    def __init__(self, returncode=0, stdout="", stderr=""):
        self.returncode = returncode
        self.stdout = stdout
        self.stderr = stderr


class EmbyPosterCompletionTestCase(unittest.TestCase):
    def test_resolve_emby_username_to_guid(self):
        payload = {
            "Items": [
                {"Id": "37adc488782f4ca498371bbad6121504", "Name": "av", "Policy": {"IsAdministrator": True}},
                {"Id": "60b421357d4d40e59bd2474da8945334", "Name": "admin", "Policy": {"IsAdministrator": True}},
            ]
        }
        with patch.object(app_module, "_emby_request_json_cached", return_value=(True, payload, "")):
            user_id, err = app_module._emby_resolve_user_id("http://emby:8096", "key", "Admin")

        self.assertEqual(err, "")
        self.assertEqual(user_id, "60b421357d4d40e59bd2474da8945334")

    def test_resolve_emby_user_keeps_valid_guid_without_query(self):
        user_id = "60b42135-7d4d-40e5-9bd2-474da8945334"
        with patch.object(app_module, "_emby_request_json_cached") as request_mock:
            resolved, err = app_module._emby_resolve_user_id("http://emby:8096", "key", user_id)

        self.assertEqual((resolved, err), (user_id, ""))
        request_mock.assert_not_called()

    def test_resolve_emby_unknown_username_returns_clear_error(self):
        payload = {"Items": [{"Id": "37adc488782f4ca498371bbad6121504", "Name": "av"}]}
        with patch.object(app_module, "_emby_request_json_cached", return_value=(True, payload, "")):
            user_id, err = app_module._emby_resolve_user_id("http://emby:8096", "key", "missing-user")

        self.assertEqual(user_id, "")
        self.assertEqual(err, "未找到 Emby 用户：missing-user")

    def test_poster_orientation_prefers_video_stream_dimensions(self):
        item = {
            "Type": "Movie",
            "PrimaryImageAspectRatio": 0.667,
            "MediaSources": [{"MediaStreams": [{"Type": "Video", "Width": 1920, "Height": 1080}]}],
        }
        self.assertEqual(app_module._emby_poster_orientation(item), "landscape")

    def test_poster_orientation_falls_back_to_image_ratio_without_video_dimensions(self):
        item = {"Type": "Movie", "PrimaryImageAspectRatio": 1.778}
        self.assertEqual(app_module._emby_poster_orientation(item), "landscape")
    def setUp(self):
        import threading
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        for name, value in [("CONFIG_DIR", temp.name), ("_EMBY_POSTER_SCHEDULER_STOP_EVENT", threading.Event())]:
            mocked = patch.object(app_module, name, value)
            mocked.start()
            self.addCleanup(mocked.stop)
        pace = patch.object(app_module.PosterGuard, "pace")
        pace.start()
        self.addCleanup(pace.stop)
        self.client = app_module.app.test_client()
        with self.client.session_transaction() as session:
            session["logged_in"] = True

    def test_item_has_primary_image(self):
        self.assertTrue(app_module._emby_item_has_primary_image({"ImageTags": {"Primary": "tag-1"}}))
        self.assertTrue(app_module._emby_item_has_primary_image({"PrimaryImageTag": "tag-2"}))
        self.assertFalse(app_module._emby_item_has_primary_image({"ImageTags": {"Backdrop": "tag-3"}}))

    def test_fetch_poster_candidates_skips_existing_images_and_keeps_cursor(self):
        payload = {
            "TotalRecordCount": 5,
            "Items": [
                {"Id": "1", "Name": "已有", "Type": "Movie", "ImageTags": {"Primary": "tag"}},
                {"Id": "2", "Name": "缺失电影", "Type": "Movie", "ProductionYear": 2024},
                {"Id": "3", "Name": "缺失剧集", "Type": "Series", "ProductionYear": 2025},
                {"Id": "4", "Name": "稍后读取", "Type": "Movie"},
            ],
        }
        with patch.object(app_module, "_emby_request_json", return_value=(True, payload, "")) as request_mock:
            result, err = app_module._emby_fetch_poster_candidates(
                "http://emby:8096",
                "key",
                "user-1",
                result_limit=2,
            )

        self.assertEqual(err, "")
        self.assertEqual([item["id"] for item in result["items"]], ["2", "3"])
        self.assertEqual(result["scanned_count"], 3)
        self.assertEqual(result["next_start_index"], 3)
        self.assertTrue(result["has_more"])
        params = request_mock.call_args.kwargs["params"]
        self.assertEqual(params["IncludeItemTypes"], "Movie,Series,Folder")
        self.assertIn("ImageTags", params["Fields"])

    def test_fetch_all_posters_and_filter_by_orientation(self):
        payload = {
            "TotalRecordCount": 3,
            "Items": [
                {"Id": "portrait", "Name": "竖向", "Type": "Movie", "ImageTags": {"Primary": "p"}, "PrimaryImageAspectRatio": 0.667},
                {"Id": "landscape", "Name": "横向", "Type": "Movie", "ImageTags": {"Primary": "l"}, "PrimaryImageAspectRatio": 1.778},
                {"Id": "missing", "Name": "缺失", "Type": "Movie"},
            ],
        }
        with patch.object(app_module, "_emby_request_json", return_value=(True, payload, "")):
            all_result, all_err = app_module._emby_fetch_poster_candidates(
                "http://emby:8096", "key", "user-1", poster_filter="all",
            )
            landscape_result, landscape_err = app_module._emby_fetch_poster_candidates(
                "http://emby:8096", "key", "user-1", poster_filter="landscape",
            )

        self.assertEqual(all_err, "")
        self.assertEqual(landscape_err, "")
        self.assertEqual([item["id"] for item in all_result["items"]], ["portrait", "landscape"])
        self.assertEqual([item["id"] for item in landscape_result["items"]], ["landscape"])
        self.assertEqual(all_result["items"][0]["poster_orientation"], "portrait")
        self.assertEqual(all_result["items"][1]["poster_orientation"], "landscape")

    def test_fetch_any_posters_includes_existing_and_missing(self):
        payload = {
            "TotalRecordCount": 2,
            "Items": [
                {"Id": "existing", "Name": "已有", "Type": "Movie", "ImageTags": {"Primary": "p"}},
                {"Id": "missing", "Name": "缺失", "Type": "Movie"},
            ],
        }
        with patch.object(app_module, "_emby_request_json", return_value=(True, payload, "")):
            result, err = app_module._emby_fetch_poster_candidates(
                "http://emby:8096", "key", "user-1", poster_filter="any",
            )

        self.assertEqual(err, "")
        self.assertEqual([item["id"] for item in result["items"]], ["existing", "missing"])

    def test_fetch_poster_candidates_supports_mixed_library_folders(self):
        payload = {
            "TotalRecordCount": 1,
            "Items": [
                {"Id": "folder-1", "Name": "动作电影", "Type": "Folder"},
            ],
        }
        with patch.object(app_module, "_emby_request_json", return_value=(True, payload, "")) as request_mock:
            result, err = app_module._emby_fetch_poster_candidates(
                "http://emby:8096",
                "key",
                "user-1",
                item_type="folder",
            )

        self.assertEqual(err, "")
        self.assertEqual(result["items"][0]["id"], "folder-1")
        self.assertEqual(result["items"][0]["type_label"], "文件夹")
        self.assertEqual(request_mock.call_args.kwargs["params"]["IncludeItemTypes"], "Folder")
        self.assertIn("Path", request_mock.call_args.kwargs["params"]["Fields"])

    def test_poster_scheduler_resumes_bounded_scan_across_runs(self):
        config = {
            "drama_calendar": {
                "emby_gap_fill": {
                    "poster_scheduler_enabled": True,
                    "poster_scheduler_library_ids": "library-1",
                    "poster_scheduler_item_types": "Movie,Series,Folder",
                    "poster_scheduler_max_items": 20,
                    "poster_scheduler_scan_limit": 5000,
                    "poster_scheduler_image_mode": "portrait",
                    "poster_scheduler_retry_count": 0,
                }
            }
        }
        runtime = {
            "base_url": "http://emby:8096",
            "api_key": "secret",
            "user_id": "user-1",
            "emby_cfg": {},
        }
        page_results = [
            ({
                "items": [],
                "scanned_count": 5000,
                "total_count": 6869,
                "next_start_index": 5000,
                "has_more": True,
            }, ""),
            ({
                "items": [{"id": "missing-1"}],
                "scanned_count": 1869,
                "total_count": 6869,
                "next_start_index": None,
                "has_more": False,
            }, ""),
        ]
        with patch.object(app_module, "_resolve_emby_poster_api_runtime", return_value=(runtime, "")), \
             patch.object(app_module, "_emby_fetch_poster_candidates", side_effect=page_results) as fetch_mock, \
             patch.object(app_module, "_emby_fetch_poster_item_detail", return_value=({}, "详情失败")):
            first = app_module._run_emby_poster_scheduler_once(config)
            self.assertEqual(first["scanned"], 5000)
            self.assertEqual(first["next_cursor"], 5000)
            self.assertEqual(fetch_mock.call_count, 1)
            result = app_module._run_emby_poster_scheduler_once(config)

        self.assertEqual(result["scanned"], 1869)
        self.assertEqual(result["candidates"], 1)
        self.assertEqual(result["failed"], 1)
        self.assertEqual(fetch_mock.call_count, 2)
        self.assertEqual(fetch_mock.call_args_list[0].kwargs["start_index"], 0)
        self.assertEqual(fetch_mock.call_args_list[1].kwargs["start_index"], 5000)
        self.assertEqual(fetch_mock.call_args_list[0].kwargs["poster_filter"], "missing")

    def test_folder_poster_falls_back_to_emby_image_metadata_when_mapping_is_unavailable(self):
        item = {
            "Id": "folder-1",
            "Name": "已有横向海报",
            "Type": "Folder",
            "Path": "/media/unmounted/影片",
            "ImageTags": {"Primary": "poster-tag"},
            "PrimaryImageAspectRatio": 1.7778,
        }

        self.assertTrue(app_module._emby_folder_has_image_file(item, {}, "landscape"))
        self.assertEqual(app_module._emby_poster_orientation(item, {}), "landscape")

        payload = {"TotalRecordCount": 1, "Items": [item]}
        with patch.object(app_module, "_emby_request_json", return_value=(True, payload, "")):
            result, err = app_module._emby_fetch_poster_candidates(
                "http://emby:8096",
                "key",
                "user-1",
                item_type="folder",
                poster_filter="landscape",
                image_mode="landscape",
            )

        self.assertEqual(err, "")
        self.assertEqual([entry["id"] for entry in result["items"]], ["folder-1"])

    def test_mixed_folder_candidates_use_poster_file_instead_of_emby_image_tag(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            parent_dir = os.path.join(temp_dir, "父目录")
            child_missing_dir = os.path.join(parent_dir, "缺封面子目录")
            child_covered_dir = os.path.join(parent_dir, "已有封面子目录")
            os.makedirs(child_missing_dir)
            os.makedirs(child_covered_dir)
            with open(os.path.join(child_covered_dir, "poster.jpg"), "wb") as handle:
                handle.write(b"existing-poster")
            payload = {
                "TotalRecordCount": 3,
                "Items": [
                    {
                        "Id": "folder-parent",
                        "Name": "父目录",
                        "Type": "Folder",
                        "Path": parent_dir,
                        "ImageTags": {"Primary": "emby-generated-parent"},
                    },
                    {
                        "Id": "folder-child-missing",
                        "Name": "缺封面子目录",
                        "Type": "Folder",
                        "Path": child_missing_dir,
                        "ImageTags": {"Primary": "emby-generated-child"},
                    },
                    {
                        "Id": "folder-child-covered",
                        "Name": "已有封面子目录",
                        "Type": "Folder",
                        "Path": child_covered_dir,
                    },
                ],
            }
            with patch.object(app_module, "_emby_request_json", return_value=(True, payload, "")):
                result, err = app_module._emby_fetch_poster_candidates(
                    "http://emby:8096",
                    "key",
                    "user-1",
                    item_type="folder",
                )

        self.assertEqual(err, "")
        self.assertEqual(
            [item["id"] for item in result["items"]],
            ["folder-parent", "folder-child-missing"],
        )

    def test_landscape_candidates_check_primary_poster(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            folder_missing_thumb = os.path.join(temp_dir, "缺横屏")
            folder_with_thumb = os.path.join(temp_dir, "已有横屏")
            os.makedirs(folder_missing_thumb)
            os.makedirs(folder_with_thumb)
            with open(os.path.join(folder_missing_thumb, "poster.jpg"), "wb") as handle:
                handle.write(b"existing-poster")
            with open(os.path.join(folder_with_thumb, "thumb.jpg"), "wb") as handle:
                handle.write(b"legacy-thumb")
            payload = {
                "TotalRecordCount": 4,
                "Items": [
                    {
                        "Id": "movie-primary-only",
                        "Name": "只有竖屏",
                        "Type": "Movie",
                        "ImageTags": {"Primary": "primary-tag"},
                    },
                    {
                        "Id": "movie-with-thumb",
                        "Name": "已有横屏",
                        "Type": "Movie",
                        "ImageTags": {"Thumb": "thumb-tag"},
                    },
                    {
                        "Id": "folder-missing-thumb",
                        "Name": "缺横屏文件夹",
                        "Type": "Folder",
                        "Path": folder_missing_thumb,
                        "ImageTags": {"Thumb": "emby-inherited-thumb"},
                    },
                    {
                        "Id": "folder-with-thumb",
                        "Name": "已有横屏文件夹",
                        "Type": "Folder",
                        "Path": folder_with_thumb,
                    },
                ],
            }
            with patch.object(app_module, "_emby_request_json", return_value=(True, payload, "")):
                result, err = app_module._emby_fetch_poster_candidates(
                    "http://emby:8096",
                    "key",
                    "user-1",
                    image_mode="landscape",
                )

        self.assertEqual(err, "")
        self.assertEqual(
            [item["id"] for item in result["items"]],
            ["movie-with-thumb", "folder-with-thumb"],
        )

    def test_legacy_both_mode_falls_back_to_portrait(self):
        payload = {
            "TotalRecordCount": 3,
            "Items": [
                {
                    "Id": "missing-both",
                    "Name": "两种都缺",
                    "Type": "Movie",
                },
                {
                    "Id": "missing-thumb",
                    "Name": "只缺横屏",
                    "Type": "Movie",
                    "ImageTags": {"Primary": "primary-tag"},
                },
                {
                    "Id": "complete",
                    "Name": "两种都有",
                    "Type": "Movie",
                    "ImageTags": {
                        "Primary": "primary-tag",
                        "Thumb": "thumb-tag",
                    },
                },
            ],
        }
        with patch.object(app_module, "_emby_request_json", return_value=(True, payload, "")):
            result, err = app_module._emby_fetch_poster_candidates(
                "http://emby:8096",
                "key",
                "user-1",
                image_mode="both",
            )

        self.assertEqual(err, "")
        self.assertEqual([item["id"] for item in result["items"]], ["missing-both"])
        self.assertEqual(result["items"][0]["missing_image_modes"], ["portrait"])

    def test_select_folder_poster_source_uses_descendant_video(self):
        folder_payload = {
            "TotalRecordCount": 1,
            "Items": [
                {"Id": "video-1", "Name": "目录中的影片", "Type": "Video"},
            ],
        }
        detail = {
            "Id": "video-1",
            "Name": "目录中的影片",
            "Type": "Video",
            "Path": "/media/mixed/动作电影/movie.strm",
        }
        with patch.object(app_module, "_emby_request_json", return_value=(True, folder_payload, "")) as request_mock, \
             patch.object(app_module, "_emby_fetch_poster_item_detail", return_value=(detail, "")):
            result, err = app_module._emby_select_folder_poster_source(
                "http://emby:8096",
                "key",
                "user-1",
                "folder-1",
            )

        self.assertEqual(err, "")
        self.assertEqual(result["Id"], "video-1")
        params = request_mock.call_args.kwargs["params"]
        self.assertEqual(params["ParentId"], "folder-1")
        self.assertEqual(params["Recursive"], "true")
        self.assertEqual(params["IncludeItemTypes"], "Movie,Episode,Video")

    def test_fetch_poster_candidates_scans_next_page_until_missing_item(self):
        responses = [
            (
                True,
                {
                    "TotalRecordCount": 3,
                    "Items": [
                        {"Id": "1", "Type": "Movie", "ImageTags": {"Primary": "a"}},
                        {"Id": "2", "Type": "Series", "ImageTags": {"Primary": "b"}},
                    ],
                },
                "",
            ),
            (
                True,
                {
                    "TotalRecordCount": 3,
                    "Items": [{"Id": "3", "Name": "终于找到", "Type": "Movie"}],
                },
                "",
            ),
        ]
        with patch.object(app_module, "_emby_request_json", side_effect=responses) as request_mock:
            result, err = app_module._emby_fetch_poster_candidates(
                "http://emby:8096",
                "key",
                "user-1",
                result_limit=10,
            )

        self.assertEqual(err, "")
        self.assertEqual([item["id"] for item in result["items"]], ["3"])
        self.assertFalse(result["has_more"])
        self.assertIsNone(result["next_start_index"])
        self.assertEqual(request_mock.call_count, 2)
        self.assertEqual(request_mock.call_args_list[1].kwargs["params"]["StartIndex"], "2")

    def test_random_position_avoids_opening_and_credits(self):
        for _ in range(30):
            position = app_module._emby_random_poster_position(1000)
            self.assertGreaterEqual(position, 120)
            self.assertLessEqual(position, 880)
        self.assertEqual(app_module._format_emby_poster_position(3723), "1:02:03")

    def test_smart_candidate_positions_cover_middle_segments(self):
        positions = app_module._emby_poster_candidate_positions(1000, candidate_count=4)

        self.assertEqual(len(positions), 4)
        self.assertEqual(positions, sorted(positions))
        self.assertTrue(all(120 <= position <= 880 for position in positions))
        self.assertLess(positions[0], 310)
        self.assertGreater(positions[-1], 690)

    def test_create_preview_uses_highest_scored_people_candidate(self):
        target = {
            "Id": "movie-people",
            "Name": "人物优先测试",
            "Type": "Movie",
        }

        def fake_extract(_ffmpeg, _media_input, output_path, position, **_kwargs):
            with open(output_path, "wb") as handle:
                handle.write((f"frame-{position}".encode("utf-8") + b"x" * 2048))
            return True, ""

        def fake_score(path):
            if "candidate-0-1" in path:
                return {
                    "score": 10500,
                    "face_count": 1,
                    "person_count": 0,
                    "quality_score": 72,
                    "selection_label": "检测到 1 张人脸",
                }
            return {
                "score": 80,
                "face_count": 0,
                "person_count": 0,
                "quality_score": 80,
                "selection_label": "未检测到明显人物，已选择画质较优画面",
            }

        with tempfile.TemporaryDirectory() as temp_dir, \
             patch.object(app_module, "EMBY_POSTER_PREVIEW_DIR", temp_dir), \
             patch.object(app_module, "_emby_find_ffmpeg_executable", return_value="/usr/bin/ffmpeg"), \
             patch.object(app_module, "_emby_poster_media_inputs", return_value=["http://emby/video"]), \
             patch.object(app_module, "_emby_poster_runtime_seconds", return_value=1000), \
             patch.object(app_module, "_emby_poster_candidate_positions", return_value=[100.0, 200.0, 300.0]), \
             patch.object(app_module, "_emby_extract_poster_frame", side_effect=fake_extract) as extract_mock, \
             patch.object(app_module, "_emby_score_poster_candidate", side_effect=fake_score):
            preview, err = app_module._create_emby_poster_preview(
                "http://emby:8096",
                "secret",
                "user-1",
                target,
            )

        self.assertEqual(err, "")
        self.assertEqual(preview["position_seconds"], 200.0)
        self.assertEqual(preview["face_count"], 1)
        self.assertEqual(preview["candidate_count"], 3)
        self.assertEqual(preview["selection_label"], "检测到 1 张人脸")
        self.assertEqual(extract_mock.call_args_list[-1].args[3], 200.0)

    def test_create_preview_stops_retrying_positions_after_media_timeout(self):
        target = {"Id": "movie-timeout", "Name": "失效影片", "Type": "Movie"}
        with tempfile.TemporaryDirectory() as temp_dir, \
             patch.object(app_module, "EMBY_POSTER_PREVIEW_DIR", temp_dir), \
             patch.object(app_module, "_emby_find_ffmpeg_executable", return_value="/usr/bin/ffmpeg"), \
             patch.object(app_module, "_emby_poster_media_inputs", return_value=["http://emby/video"]), \
             patch.object(app_module, "_emby_poster_runtime_seconds", return_value=1000), \
             patch.object(app_module, "_emby_poster_candidate_positions", return_value=[100.0, 200.0, 300.0]), \
             patch.object(app_module, "_emby_extract_poster_frame", return_value=(False, "FFmpeg 截帧超时")) as extract_mock:
            preview, err = app_module._create_emby_poster_preview(
                "http://emby:8096",
                "secret",
                "user-1",
                target,
            )

        self.assertEqual(preview, {
            "source_item_id": "movie-timeout",
            "source_item_type": "Movie",
            "source_title": "失效影片",
        })
        self.assertEqual(err, "媒体读取超时，无法生成任何预览画面")
        self.assertEqual(extract_mock.call_count, 1)
        self.assertLessEqual(extract_mock.call_args.kwargs["timeout"], 12)

    def test_create_preview_fast_mode_extracts_only_one_full_size_frame(self):
        target = {"Id": "movie-fast", "Name": "快速预览", "Type": "Movie"}

        def fake_extract(_ffmpeg, _media_input, output_path, _position, **_kwargs):
            with open(output_path, "wb") as handle:
                handle.write(b"fast-frame")
            return True, ""

        with tempfile.TemporaryDirectory() as temp_dir, \
             patch.object(app_module, "EMBY_POSTER_PREVIEW_DIR", temp_dir), \
             patch.object(app_module, "_emby_find_ffmpeg_executable", return_value="/usr/bin/ffmpeg"), \
             patch.object(app_module, "_emby_poster_media_inputs", return_value=["http://emby/video"]), \
             patch.object(app_module, "_emby_poster_runtime_seconds", return_value=1000), \
             patch.object(app_module, "_emby_random_poster_position", return_value=321.0), \
             patch.object(app_module, "_emby_extract_poster_frame", side_effect=fake_extract) as extract_mock, \
             patch.object(app_module, "_emby_score_poster_candidate") as score_mock:
            preview, err = app_module._create_emby_poster_preview(
                "http://emby:8096",
                "secret",
                "user-1",
                target,
                fast_mode=True,
            )

        self.assertEqual(err, "")
        self.assertEqual(preview["position_seconds"], 321.0)
        self.assertEqual(preview["selection_label"], "快速随机截取画面")
        self.assertEqual(extract_mock.call_count, 1)
        self.assertEqual(extract_mock.call_args.kwargs["width"], app_module.EMBY_POSTER_WIDTH)
        self.assertEqual(extract_mock.call_args.kwargs["height"], app_module.EMBY_POSTER_HEIGHT)
        score_mock.assert_not_called()

    def test_stream_url_encodes_token_and_media_source(self):
        urls = app_module._emby_poster_stream_urls(
            "http://emby:8096",
            "a b&c",
            {"Id": "movie-1", "MediaSources": [{"Id": "source 1"}]},
        )
        self.assertEqual(len(urls), 2)
        self.assertIn("api_key=a+b%26c", urls[0])
        self.assertIn("MediaSourceId=source+1", urls[0])
        self.assertNotIn("a b&c", urls[0])

    def test_normalize_poster_path_mappings(self):
        mappings = app_module._normalize_emby_poster_path_mappings(
            "/media/光鸭 => /CloudNAS/guangya\n/media/115|/CloudNAS/115open"
        )
        mapping_by_source = {item["emby_path"]: item["local_path"] for item in mappings}
        self.assertEqual(mapping_by_source["/media/光鸭"], "/CloudNAS/guangya")
        self.assertEqual(mapping_by_source["/media/115"], "/CloudNAS/115open")
        self.assertIn("/media/光鸭 => /CloudNAS/guangya", app_module._emby_poster_path_mappings_text(mappings))

    def test_save_sidecar_uses_explicit_path_mapping(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            movie_dir = os.path.join(temp_dir, "电影", "2046 (2004) {tmdb-844}")
            os.makedirs(movie_dir)
            cfg = {
                "poster_path_mappings": [
                    {"emby_path": "/media/光鸭", "local_path": temp_dir},
                ],
                "duplicate_source_rules": [],
            }
            item = {
                "Id": "movie-1",
                "Type": "Movie",
                "Path": "/media/光鸭/电影/2046 (2004) {tmdb-844}/2046 (2004) - 1080p.strm",
            }

            result, err = app_module._save_emby_poster_sidecar(item, cfg, b"jpeg-content")
            repeated, repeated_err = app_module._save_emby_poster_sidecar(item, cfg, b"jpeg-content")
            _, conflict_err = app_module._save_emby_poster_sidecar(item, cfg, b"different-image")

            poster_path = os.path.join(movie_dir, "poster.jpg")
            self.assertEqual(err, "")
            self.assertEqual(result["path"], poster_path)
            with open(poster_path, "rb") as handle:
                self.assertEqual(handle.read(), b"jpeg-content")
            self.assertEqual(repeated_err, "")
            self.assertTrue(repeated["already_exists"])
            self.assertIn("避免覆盖", conflict_err)

    def test_sidecar_candidates_can_reuse_duplicate_source_rule(self):
        cfg = {
            "poster_path_mappings": [],
            "duplicate_source_rules": [{"label": "光鸭", "path": "/CloudNAS/guangya/"}],
        }
        candidates = app_module._emby_poster_sidecar_candidates(
            "/media/光鸭/电影/2046/2046.strm",
            cfg,
        )
        candidate_paths = [item["path"] for item in candidates]
        self.assertIn("/CloudNAS/guangya/电影/2046/2046.strm", candidate_paths)

    def test_save_sidecar_for_mixed_library_folder_uses_folder_itself(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            mixed_folder = os.path.join(temp_dir, "动作电影")
            os.makedirs(mixed_folder)
            item = {
                "Id": "folder-1",
                "Type": "Folder",
                "Path": mixed_folder,
            }

            result, err = app_module._save_emby_poster_sidecar(item, {}, b"folder-jpeg")

            self.assertEqual(err, "")
            self.assertEqual(result["path"], os.path.join(mixed_folder, "poster.jpg"))
            with open(result["path"], "rb") as handle:
                self.assertEqual(handle.read(), b"folder-jpeg")

    def test_save_landscape_sidecar_uses_poster_filename(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            item = {
                "Id": "folder-1",
                "Type": "Folder",
                "Path": temp_dir,
            }

            result, err = app_module._save_emby_poster_sidecar(
                item,
                {},
                b"thumb-jpeg",
                image_mode="landscape",
            )

            self.assertEqual(err, "")
            self.assertEqual(result["filename"], "poster.jpg")
            self.assertEqual(result["path"], os.path.join(temp_dir, "poster.jpg"))

    def test_save_sidecar_can_explicitly_replace_existing_poster(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            poster_path = os.path.join(temp_dir, "poster.jpg")
            with open(poster_path, "wb") as handle:
                handle.write(b"old-poster")
            item = {"Id": "movie-1", "Type": "Movie", "Path": os.path.join(temp_dir, "movie.strm")}

            result, err = app_module._save_emby_poster_sidecar(
                item, {}, b"new-poster", image_mode="landscape", replace_existing=True,
            )

            self.assertEqual(err, "")
            self.assertEqual(result["path"], poster_path)
            with open(poster_path, "rb") as handle:
                self.assertEqual(handle.read(), b"new-poster")

    def test_folder_poster_detection_uses_path_mapping(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            local_folder = os.path.join(temp_dir, "分类", "动作电影")
            os.makedirs(local_folder)
            with open(os.path.join(local_folder, "poster.jpg"), "wb") as handle:
                handle.write(b"mapped-poster")
            item = {
                "Id": "folder-1",
                "Type": "Folder",
                "Path": "/media/mixed/分类/动作电影",
            }
            cfg = {
                "poster_path_mappings": [
                    {"emby_path": "/media/mixed", "local_path": temp_dir},
                ],
            }

            self.assertTrue(app_module._emby_folder_has_poster_file(item, cfg))

    def test_emby_primary_image_path_in_strm_directory_counts_as_sidecar(self):
        item = {
            "Id": "movie-1",
            "Type": "Movie",
            "Path": "/media/光鸭/电影/2046/2046.strm",
        }
        image_info = {
            "ImageType": "Primary",
            "Path": "/media/光鸭/电影/2046/2046-poster.jpg",
        }
        self.assertTrue(app_module._emby_primary_image_is_media_sidecar(item, image_info))
        self.assertFalse(
            app_module._emby_primary_image_is_media_sidecar(
                item,
                {"ImageType": "Primary", "Path": "/config/metadata/poster.jpg"},
            )
        )

    def test_emby_primary_image_path_in_mixed_folder_counts_as_sidecar(self):
        item = {
            "Id": "folder-1",
            "Type": "Folder",
            "Path": "/media/mixed/动作电影",
        }
        image_info = {
            "ImageType": "Primary",
            "Path": "/media/mixed/动作电影/poster.jpg",
        }
        self.assertTrue(app_module._emby_primary_image_is_media_sidecar(item, image_info))
        self.assertFalse(
            app_module._emby_primary_image_is_media_sidecar(
                item,
                {
                    "ImageType": "Primary",
                    "Path": "/media/mixed/动作电影/folder.jpg",
                },
            )
        )

    def test_extract_frame_uses_two_to_three_center_crop(self):
        with patch.object(
            app_module.subprocess,
            "run",
            return_value=_FakeCompletedProcess(returncode=0),
        ) as run_mock, patch.object(app_module, "_emby_validate_poster_image", return_value=True):
            ok, err = app_module._emby_extract_poster_frame(
                "/usr/bin/ffmpeg",
                "/media/movie.mkv",
                "/tmp/poster.jpg",
                123.5,
            )

        self.assertTrue(ok)
        self.assertEqual(err, "")
        command = run_mock.call_args.args[0]
        video_filter = command[command.index("-vf") + 1]
        self.assertIn("scale=1000:1500", video_filter)
        self.assertIn("crop=1000:1500", video_filter)
        self.assertEqual(command[command.index("-map") + 1], "0:V:0")

    def test_extract_frame_supports_sixteen_to_nine_center_crop(self):
        with patch.object(
            app_module.subprocess,
            "run",
            return_value=_FakeCompletedProcess(returncode=0),
        ) as run_mock, patch.object(app_module, "_emby_validate_poster_image", return_value=True):
            ok, err = app_module._emby_extract_poster_frame(
                "/usr/bin/ffmpeg",
                "/media/movie.mkv",
                "/tmp/thumb.jpg",
                123.5,
                width=1920,
                height=1080,
            )

        self.assertTrue(ok)
        self.assertEqual(err, "")
        command = run_mock.call_args.args[0]
        video_filter = command[command.index("-vf") + 1]
        self.assertIn("scale=1920:1080", video_filter)
        self.assertIn("crop=1920:1080", video_filter)

    def test_upload_primary_image_retries_emby_prefix_and_sends_base64_body(self):
        image_bytes = b"jpeg-content"
        with patch.object(
            app_module,
            "_requests_post",
            side_effect=[_FakeResponse(404), _FakeResponse(204)],
        ) as post_mock:
            ok, err = app_module._emby_upload_primary_image(
                "http://emby:8096",
                "secret",
                "item-1",
                image_bytes,
            )

        self.assertTrue(ok)
        self.assertEqual(err, "")
        self.assertEqual(post_mock.call_count, 2)
        self.assertTrue(post_mock.call_args_list[1].args[0].endswith("/emby/Items/item-1/Images/Primary"))
        self.assertEqual(post_mock.call_args_list[1].kwargs["data"], base64.b64encode(image_bytes))
        self.assertEqual(
            post_mock.call_args_list[1].kwargs["headers"]["Content-Type"],
            "image/jpeg",
        )

    def test_upload_landscape_image_uses_emby_thumb_type(self):
        with patch.object(
            app_module,
            "_requests_post",
            return_value=_FakeResponse(204),
        ) as post_mock:
            ok, err = app_module._emby_upload_primary_image(
                "http://emby:8096",
                "secret",
                "item-1",
                b"thumb-content",
                image_type="Thumb",
            )

        self.assertTrue(ok)
        self.assertEqual(err, "")
        self.assertTrue(post_mock.call_args.args[0].endswith("/Items/item-1/Images/Thumb"))

    def test_verify_primary_image_download_checks_real_image_bytes(self):
        from PIL import Image

        buffer = io.BytesIO()
        Image.new("RGB", (1000, 1500), color=(10, 20, 30)).save(buffer, format="JPEG")
        item = {"Id": "movie-1", "ImageTags": {"Primary": "tag-1"}}
        with patch.object(
            app_module,
            "_requests_get",
            return_value=_FakeResponse(200, content=buffer.getvalue()),
        ):
            ok, err = app_module._emby_verify_primary_image_download(
                "http://emby:8096",
                "secret",
                item,
            )

        self.assertTrue(ok)
        self.assertEqual(err, "")

    def test_verify_landscape_image_download_uses_thumb_endpoint(self):
        from PIL import Image

        buffer = io.BytesIO()
        Image.new("RGB", (1920, 1080), color=(30, 40, 50)).save(buffer, format="JPEG")
        item = {"Id": "movie-1", "ImageTags": {"Thumb": "thumb-tag"}}
        with patch.object(
            app_module,
            "_requests_get",
            return_value=_FakeResponse(200, content=buffer.getvalue()),
        ) as get_mock:
            ok, err = app_module._emby_verify_primary_image_download(
                "http://emby:8096",
                "secret",
                item,
                image_type="Thumb",
                max_width=1920,
            )

        self.assertTrue(ok)
        self.assertEqual(err, "")
        self.assertTrue(get_mock.call_args.args[0].endswith("/Items/movie-1/Images/Thumb"))

    def test_preview_image_route_serves_file_from_preview_directory(self):
        token = "b" * 32
        with tempfile.TemporaryDirectory() as temp_dir, \
             patch.object(app_module, "EMBY_POSTER_PREVIEW_DIR", temp_dir):
            image_path = os.path.join(temp_dir, f"{token}.jpg")
            metadata_path = os.path.join(temp_dir, f"{token}.json")
            with open(image_path, "wb") as handle:
                handle.write(b"preview-jpeg")
            with open(metadata_path, "w", encoding="utf-8") as handle:
                handle.write('{"created_at": %s}' % time.time())

            response = self.client.get(f"/api/emby/poster/preview/{token}.jpg")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.content_type, "image/jpeg")
        self.assertEqual(response.data, b"preview-jpeg")

    def test_poster_items_api_returns_missing_items(self):
        result = {
            "items": [{"id": "movie-1", "name": "测试电影", "type": "Movie"}],
            "scanned_count": 5,
            "total_count": 5,
            "next_start_index": None,
            "has_more": False,
        }
        runtime = {
            "base_url": "http://emby:8096",
            "api_key": "secret",
            "user_id": "user-1",
        }
        with patch.object(app_module, "load_config", return_value={}), \
             patch.object(app_module, "_resolve_emby_poster_api_runtime", return_value=(runtime, "")), \
             patch.object(app_module, "_emby_fetch_poster_candidates", return_value=(result, "")) as fetch_mock:
            response = self.client.get(
                "/api/emby/poster/items?item_type=movie&image_mode=landscape&poster_filter=portrait&scan_limit=450"
            )

        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        self.assertTrue(payload["success"])
        self.assertEqual(payload["items"][0]["id"], "movie-1")
        self.assertEqual(fetch_mock.call_args.kwargs["image_mode"], "landscape")
        self.assertEqual(fetch_mock.call_args.kwargs["poster_filter"], "portrait")
        self.assertEqual(fetch_mock.call_args.kwargs["scan_limit"], 450)

    def test_preview_api_allows_folder_with_emby_primary_but_without_poster_file(self):
        runtime = {
            "base_url": "http://emby:8096",
            "api_key": "secret",
            "user_id": "user-1",
            "emby_cfg": {},
        }
        preview = {
            "token": "d" * 32,
            "item_name": "动作分类",
            "source_item_id": "video-1",
            "source_title": "示例影片",
            "position_seconds": 120,
            "position_label": "00:02:00",
            "selection_label": "检测到 2 张人脸",
            "face_count": 2,
            "candidate_count": 4,
        }
        with tempfile.TemporaryDirectory() as temp_dir, \
             patch.object(app_module, "load_config", return_value={}), \
             patch.object(app_module, "_resolve_emby_poster_api_runtime", return_value=(runtime, "")), \
             patch.object(
                 app_module,
                 "_emby_fetch_poster_item_detail",
                 return_value=({
                     "Id": "folder-1",
                     "Name": "动作分类",
                     "Type": "Folder",
                     "Path": temp_dir,
                     "ImageTags": {"Primary": "emby-inherited"},
                 }, ""),
             ), \
             patch.object(app_module, "_create_emby_poster_preview", return_value=(preview, "")) as create_mock:
            response = self.client.post(
                "/api/emby/poster/preview",
                json={"item_id": "folder-1", "image_mode": "landscape"},
            )

        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        self.assertTrue(payload["success"])
        self.assertEqual(payload["image_mode"], "landscape")
        self.assertEqual(payload["image_type"], "Primary")
        self.assertEqual(payload["sidecar_filename"], "poster.jpg")
        self.assertEqual(payload["selection_label"], "检测到 2 张人脸")
        self.assertEqual(payload["face_count"], 2)
        self.assertEqual(payload["candidate_count"], 4)
        create_mock.assert_called_once()
        self.assertEqual(create_mock.call_args.kwargs["image_mode"], "landscape")

    def test_preview_failure_marks_only_unplayable_media_as_deletable(self):
        runtime = {
            "base_url": "http://emby:8096",
            "api_key": "secret",
            "user_id": "user-1",
            "emby_cfg": {},
        }
        target = {"Id": "movie-1", "Name": "损坏电影", "Type": "Movie"}
        cases = (
            ("视频截帧失败：moov atom not found", True),
            ("视频截帧失败：https://emby/Videos/movie-1/stream: Server returned 404 Not Found", True),
            ("无法访问媒体文件，也无法建立 Emby 视频流", True),
            ("媒体读取超时，无法生成任何预览画面", True),
            ("未找到 FFmpeg，请先在运行环境中安装 FFmpeg", False),
            ("视频截帧失败：FFmpeg 截帧超时", False),
            ("保存预览信息失败：Permission denied", False),
        )
        for message, expected in cases:
            with self.subTest(message=message), \
                 patch.object(app_module, "load_config", return_value={}), \
                 patch.object(app_module, "_resolve_emby_poster_api_runtime", return_value=(runtime, "")), \
                 patch.object(app_module, "_emby_fetch_poster_item_detail", return_value=(target, "")), \
                 patch.object(app_module, "_create_emby_poster_preview", return_value=({}, message)):
                response = self.client.post(
                    "/api/emby/poster/preview",
                    json={"item_id": "movie-1", "image_mode": "portrait"},
                )

            self.assertEqual(response.status_code, 422)
            self.assertEqual(response.get_json().get("deletable"), expected)

    def test_apply_api_writes_preview_then_removes_cache(self):
        runtime = {
            "base_url": "http://emby:8096",
            "api_key": "secret",
            "user_id": "user-1",
        }
        metadata = {
            "item_id": "movie-1",
            "item_name": "测试电影",
            "server_signature": app_module._emby_poster_server_signature(
                runtime["base_url"], runtime["api_key"]
            ),
        }
        with tempfile.TemporaryDirectory() as temp_dir:
            image_path = os.path.join(temp_dir, "preview.jpg")
            with open(image_path, "wb") as handle:
                handle.write(b"jpeg-content")
            with patch.object(app_module, "load_config", return_value={}), \
                 patch.object(app_module, "_load_emby_poster_preview", return_value=(metadata, image_path, "")), \
                 patch.object(app_module, "_resolve_emby_poster_api_runtime", return_value=(runtime, "")), \
                 patch.object(
                     app_module,
                     "_emby_fetch_poster_item_detail",
                     side_effect=[
                         ({"Id": "movie-1", "Name": "测试电影", "Type": "Movie", "Path": "/media/movie.strm"}, ""),
                         ({"Id": "movie-1", "Name": "测试电影", "Type": "Movie", "ImageTags": {"Primary": "tag"}}, ""),
                     ],
                 ), \
                 patch.object(
                     app_module,
                     "_save_emby_poster_sidecar",
                     return_value=({"path": "/media/movie/poster.jpg"}, ""),
                 ) as sidecar_mock, \
                 patch.object(app_module, "_emby_upload_primary_image", return_value=(True, "")) as upload_mock, \
                 patch.object(app_module, "_emby_verify_primary_image_download", return_value=(True, "")), \
                 patch.object(
                     app_module,
                     "_emby_fetch_primary_image_info",
                     return_value=({"ImageType": "Primary", "Path": "/config/metadata/poster.jpg"}, ""),
                 ), \
                 patch.object(app_module, "_update_emby_poster_preview_metadata", return_value=(metadata, "")), \
                 patch.object(app_module, "_delete_emby_poster_preview") as delete_mock:
                response = self.client.post(
                    "/api/emby/poster/apply",
                    json={"token": "a" * 32, "item_id": "movie-1"},
                )

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.get_json()["success"])
        sidecar_mock.assert_called_once()
        self.assertEqual(upload_mock.call_args.args[3], b"jpeg-content")
        delete_mock.assert_called_once_with("a" * 32)

    def test_apply_api_prompts_for_existing_sidecar_before_updating_emby(self):
        runtime = {
            "base_url": "http://emby:8096",
            "api_key": "secret",
            "user_id": "user-1",
            "emby_cfg": {},
        }
        metadata = {
            "item_id": "movie-1",
            "item_name": "测试电影",
            "server_signature": app_module._emby_poster_server_signature(
                runtime["base_url"], runtime["api_key"]
            ),
        }
        with tempfile.TemporaryDirectory() as temp_dir:
            image_path = os.path.join(temp_dir, "preview.jpg")
            poster_path = os.path.join(temp_dir, "poster.jpg")
            with open(image_path, "wb") as handle:
                handle.write(b"new-poster")
            with open(poster_path, "wb") as handle:
                handle.write(b"old-poster")
            target = {
                "Id": "movie-1",
                "Name": "测试电影",
                "Type": "Movie",
                "Path": os.path.join(temp_dir, "movie.strm"),
                "ImageTags": {},
            }
            with patch.object(app_module, "load_config", return_value={}), \
                 patch.object(app_module, "_load_emby_poster_preview", return_value=(metadata, image_path, "")), \
                 patch.object(app_module, "_resolve_emby_poster_api_runtime", return_value=(runtime, "")), \
                 patch.object(app_module, "_emby_fetch_poster_item_detail", return_value=(target, "")), \
                 patch.object(app_module, "_emby_upload_primary_image", return_value=(True, "")) as upload_mock:
                response = self.client.post(
                    "/api/emby/poster/apply",
                    json={"token": "b" * 32, "item_id": "movie-1"},
                )

        self.assertEqual(response.status_code, 409)
        payload = response.get_json()
        self.assertEqual(payload["conflict"], "poster_exists")
        self.assertTrue(payload["can_replace"])
        self.assertEqual(payload["existing_filename"], "poster.jpg")
        upload_mock.assert_not_called()

    def test_apply_api_can_replace_sidecar_after_conflict_confirmation(self):
        runtime = {
            "base_url": "http://emby:8096",
            "api_key": "secret",
            "user_id": "user-1",
            "emby_cfg": {},
        }
        metadata = {
            "item_id": "movie-1",
            "item_name": "测试电影",
            "server_signature": app_module._emby_poster_server_signature(
                runtime["base_url"], runtime["api_key"]
            ),
        }
        with tempfile.TemporaryDirectory() as temp_dir:
            image_path = os.path.join(temp_dir, "preview.jpg")
            poster_path = os.path.join(temp_dir, "poster.jpg")
            with open(image_path, "wb") as handle:
                handle.write(b"new-poster")
            with open(poster_path, "wb") as handle:
                handle.write(b"old-poster")
            target = {
                "Id": "movie-1",
                "Name": "测试电影",
                "Type": "Movie",
                "Path": os.path.join(temp_dir, "movie.strm"),
                "ImageTags": {},
            }
            verified_target = {**target, "ImageTags": {"Primary": "new-primary"}}
            with patch.object(app_module, "load_config", return_value={}), \
                 patch.object(app_module, "_load_emby_poster_preview", return_value=(metadata, image_path, "")), \
                 patch.object(app_module, "_resolve_emby_poster_api_runtime", return_value=(runtime, "")), \
                 patch.object(
                     app_module,
                     "_emby_fetch_poster_item_detail",
                     side_effect=[(target, ""), (verified_target, "")],
                 ), \
                 patch.object(app_module, "_emby_upload_primary_image", return_value=(True, "")), \
                 patch.object(app_module, "_emby_verify_primary_image_download", return_value=(True, "")), \
                 patch.object(
                     app_module,
                     "_emby_fetch_primary_image_info",
                     return_value=({"ImageType": "Primary", "Path": "/config/metadata/poster.jpg"}, ""),
                 ), \
                 patch.object(app_module, "_update_emby_poster_preview_metadata", return_value=(metadata, "")), \
                 patch.object(app_module, "_delete_emby_poster_preview"):
                response = self.client.post(
                    "/api/emby/poster/apply",
                    json={
                        "token": "b" * 32,
                        "item_id": "movie-1",
                        "replace_existing": True,
                    },
                )

            with open(poster_path, "rb") as handle:
                saved_poster = handle.read()

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.get_json()["success"])
        self.assertEqual(saved_poster, b"new-poster")

    def test_apply_api_replaces_folder_emby_primary_when_poster_file_is_missing(self):
        runtime = {
            "base_url": "http://emby:8096",
            "api_key": "secret",
            "user_id": "user-1",
            "emby_cfg": {},
        }
        metadata = {
            "item_id": "folder-1",
            "item_name": "动作分类",
            "item_type": "Folder",
            "server_signature": app_module._emby_poster_server_signature(
                runtime["base_url"], runtime["api_key"]
            ),
        }
        with tempfile.TemporaryDirectory() as temp_dir:
            folder_path = os.path.join(temp_dir, "动作分类")
            os.makedirs(folder_path)
            image_path = os.path.join(temp_dir, "preview.jpg")
            with open(image_path, "wb") as handle:
                handle.write(b"folder-jpeg-content")
            target = {
                "Id": "folder-1",
                "Name": "动作分类",
                "Type": "Folder",
                "Path": folder_path,
                "ImageTags": {"Primary": "old-emby-primary"},
            }
            verified_target = {
                **target,
                "ImageTags": {"Primary": "new-generated-primary"},
            }
            with patch.object(app_module, "load_config", return_value={}), \
                 patch.object(app_module, "_load_emby_poster_preview", return_value=(metadata, image_path, "")), \
                 patch.object(app_module, "_resolve_emby_poster_api_runtime", return_value=(runtime, "")), \
                 patch.object(
                     app_module,
                     "_emby_fetch_poster_item_detail",
                     side_effect=[(target, ""), (verified_target, "")],
                 ), \
                 patch.object(
                     app_module,
                     "_save_emby_poster_sidecar",
                     return_value=({"path": os.path.join(folder_path, "poster.jpg")}, ""),
                 ) as sidecar_mock, \
                 patch.object(app_module, "_emby_upload_primary_image", return_value=(True, "")) as upload_mock, \
                 patch.object(app_module, "_emby_verify_primary_image_download", return_value=(True, "")), \
                 patch.object(
                     app_module,
                     "_emby_fetch_primary_image_info",
                     return_value=({"ImageType": "Primary", "Path": "/config/metadata/folder.jpg"}, ""),
                 ), \
                 patch.object(app_module, "_update_emby_poster_preview_metadata", return_value=(metadata, "")), \
                 patch.object(app_module, "_delete_emby_poster_preview") as delete_mock:
                response = self.client.post(
                    "/api/emby/poster/apply",
                    json={"token": "f" * 32, "item_id": "folder-1"},
                )

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.get_json()["success"])
        self.assertEqual(upload_mock.call_args.args[3], b"folder-jpeg-content")
        sidecar_mock.assert_called_once()
        delete_mock.assert_called_once_with("f" * 32)

    def test_apply_api_landscape_uses_primary_and_poster_sidecar(self):
        runtime = {
            "base_url": "http://emby:8096",
            "api_key": "secret",
            "user_id": "user-1",
            "emby_cfg": {},
        }
        metadata = {
            "item_id": "movie-1",
            "item_name": "横屏测试",
            "item_type": "Movie",
            "image_mode": "landscape",
            "image_type": "Primary",
            "sidecar_filename": "poster.jpg",
            "server_signature": app_module._emby_poster_server_signature(
                runtime["base_url"], runtime["api_key"]
            ),
        }
        with tempfile.TemporaryDirectory() as temp_dir:
            image_path = os.path.join(temp_dir, "preview.jpg")
            with open(image_path, "wb") as handle:
                handle.write(b"landscape-jpeg")
            target = {
                "Id": "movie-1",
                "Name": "横屏测试",
                "Type": "Movie",
                "Path": "/media/movie.strm",
                "ImageTags": {},
            }
            verified_target = {
                **target,
                "ImageTags": {"Primary": "new-primary"},
            }
            with patch.object(app_module, "load_config", return_value={}), \
                 patch.object(app_module, "_load_emby_poster_preview", return_value=(metadata, image_path, "")), \
                 patch.object(app_module, "_resolve_emby_poster_api_runtime", return_value=(runtime, "")), \
                 patch.object(
                     app_module,
                     "_emby_fetch_poster_item_detail",
                     side_effect=[(target, ""), (verified_target, "")],
                 ), \
                 patch.object(
                     app_module,
                     "_save_emby_poster_sidecar",
                     return_value=({"path": "/media/poster.jpg", "filename": "poster.jpg"}, ""),
                 ) as sidecar_mock, \
                 patch.object(app_module, "_emby_upload_primary_image", return_value=(True, "")) as upload_mock, \
                 patch.object(app_module, "_emby_verify_primary_image_download", return_value=(True, "")) as verify_mock, \
                 patch.object(
                     app_module,
                     "_emby_fetch_primary_image_info",
                     return_value=({"ImageType": "Primary", "Path": "/config/metadata/poster.jpg"}, ""),
                 ), \
                 patch.object(app_module, "_update_emby_poster_preview_metadata", return_value=(metadata, "")), \
                 patch.object(app_module, "_delete_emby_poster_preview"):
                response = self.client.post(
                    "/api/emby/poster/apply",
                    json={"token": "e" * 32, "item_id": "movie-1"},
                )

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.get_json()["success"])
        self.assertEqual(upload_mock.call_args.kwargs["image_type"], "Primary")
        self.assertEqual(verify_mock.call_args.kwargs["image_type"], "Primary")
        self.assertEqual(sidecar_mock.call_args.kwargs["image_mode"], "landscape")

    def test_apply_api_keeps_emby_image_when_sidecar_directory_is_unavailable(self):
        runtime = {
            "base_url": "http://emby:8096",
            "api_key": "secret",
            "user_id": "user-1",
            "emby_cfg": {},
        }
        metadata = {
            "item_id": "movie-1",
            "item_name": "测试电影",
            "server_signature": app_module._emby_poster_server_signature(
                runtime["base_url"], runtime["api_key"]
            ),
        }
        with tempfile.TemporaryDirectory() as temp_dir:
            image_path = os.path.join(temp_dir, "preview.jpg")
            with open(image_path, "wb") as handle:
                handle.write(b"jpeg-content")
            with patch.object(app_module, "load_config", return_value={}), \
                 patch.object(app_module, "_load_emby_poster_preview", return_value=(metadata, image_path, "")), \
                 patch.object(app_module, "_resolve_emby_poster_api_runtime", return_value=(runtime, "")), \
                 patch.object(
                     app_module,
                     "_emby_fetch_poster_item_detail",
                     side_effect=[
                         ({"Id": "movie-1", "Name": "测试电影", "Type": "Movie", "Path": "/media/movie.strm"}, ""),
                         ({"Id": "movie-1", "Name": "测试电影", "Type": "Movie", "ImageTags": {"Primary": "tag"}}, ""),
                     ],
                 ), \
                 patch.object(app_module, "_emby_upload_primary_image", return_value=(True, "")), \
                 patch.object(app_module, "_emby_verify_primary_image_download", return_value=(True, "")), \
                 patch.object(
                     app_module,
                     "_emby_fetch_primary_image_info",
                     return_value=({"ImageType": "Primary", "Path": "/config/metadata/poster.jpg"}, ""),
                 ), \
                 patch.object(app_module, "_update_emby_poster_preview_metadata", return_value=({**metadata, "emby_applied_at": time.time()}, "")), \
                 patch.object(
                     app_module,
                     "_save_emby_poster_sidecar",
                     return_value=({"media_path": "/media/movie.strm"}, "目录不可写"),
                 ), \
                 patch.object(app_module, "_delete_emby_poster_preview") as delete_mock:
                response = self.client.post(
                    "/api/emby/poster/apply",
                    json={"token": "c" * 32, "item_id": "movie-1"},
                )

        self.assertEqual(response.status_code, 200)
        payload = response.get_json()
        self.assertTrue(payload["success"])
        self.assertTrue(payload["partial"])
        self.assertTrue(payload["emby_updated"])
        delete_mock.assert_not_called()

    def test_poster_tab_renders_manual_completion_ui(self):
        context = {
            "base_url": "http://emby:8096",
            "has_api_key": True,
            "user_id": "user-1",
            "connection_error": "",
            "scan_duplicates": False,
            "emby_libraries": [{"id": "lib-1", "name": "电影", "type": "movies"}],
            "duplicate_scan_state": {},
            "duplicate_scan_status_url": "",
            "poster_state_scope": "poster-scope-1",
        }
        with patch.object(app_module, "load_config", return_value={}), \
             patch.object(app_module, "_build_emby_manage_context", return_value=context):
            response = self.client.get("/emby_manage?tab=poster")

        body = response.get_data(as_text=True)
        js_body = self.client.get("/static/pages/emby_manage.js").get_data(as_text=True)
        self.assertEqual(response.status_code, 200)
        self.assertIn('/static/pages/emby_manage.js', body)
        self.assertIn('id="embyPosterPanel"', body)
        self.assertIn('data-poster-scope="poster-scope-1"', body)
        self.assertIn('id="embyPosterSearchForm"', body)
        self.assertIn("海报补全", body)
        self.assertIn("1000 × 1500", body)
        self.assertIn("横竖屏均保存为 poster.jpg", body)
        self.assertIn("已有 poster.jpg 可选择覆盖或跳过", body)
        self.assertIn("本批次全部覆盖", js_body)
        self.assertIn("本批次全部跳过", js_body)
        self.assertIn("conflictPolicy = { value: 'ask' }", js_body)
        self.assertIn("跳过 ${skipped} 个", js_body)
        self.assertIn('id="embyPosterImageMode"', body)
        self.assertIn('id="embyPosterFilter"', body)
        self.assertIn("所有已有海报", body)
        self.assertIn("所有媒体（自由横竖）", body)
        self.assertIn("所有竖向海报", body)
        self.assertIn("所有横向海报", body)
        self.assertIn("批量设为竖屏", body)
        self.assertIn("批量设为横屏", body)
        self.assertNotIn("竖屏 + 横屏同时生成", body)
        self.assertIn("生成横向海报 · 1920 × 1080", body)
        self.assertIn("emby-poster-preview-switch", js_body)
        self.assertIn("智能优先人脸和人物", body)
        self.assertIn("仅混合库文件夹", body)
        self.assertIn("页面不会自动扫描", body)
        self.assertIn('id="embyPosterSelectAll"', body)
        self.assertIn("全选当前页", body)
        self.assertIn('id="embyPosterSelectAllResults"', body)
        self.assertIn("全选全部结果", body)
        self.assertIn("function getSelectedPosterEntries()", js_body)
        self.assertIn("getPosterCardForBatch", js_body)
        self.assertIn("return Array.from(renderedItems.entries());", js_body)
        self.assertIn('id="embyPosterBatchPreview"', body)
        self.assertIn('id="embyPosterBatchApply"', body)
        self.assertIn('id="embyPosterDeleteFailed"', body)
        self.assertIn("deleteUnplayableMedia", js_body)
        self.assertIn("仅删除无法生成任何预览的电影媒体", js_body)
        self.assertIn("可能按 Emby 设置同时删除源媒体文件", js_body)
        self.assertIn('id="embyPosterPagination"', body)
        self.assertIn('id="embyPosterPagePrevious"', body)
        self.assertIn('id="embyPosterPageNext"', body)
        self.assertIn('id="embyPosterPageInfo"', body)
        self.assertIn("每页最多 50 个结果", body)
        self.assertIn("const posterPageSize = 50", js_body)
        self.assertIn("function renderPosterPage({ scrollToPage = false } = {})", js_body)
        self.assertIn("function goToPosterPage(page, { scrollToPage = true } = {})", js_body)
        self.assertIn("posterItemStates.set(itemId, snapshot)", js_body)
        self.assertIn('id="embyPosterTitleLocator"', body)
        self.assertIn('id="embyPosterTitleKeyword"', body)
        self.assertLess(body.index('id="embyPosterBulkBar"'), body.index('id="embyPosterTitleLocator"'))
        self.assertLess(body.index('id="embyPosterTitleLocator"'), body.index('id="embyPosterBatchPreview"'))
        self.assertIn("结果内查找标题", body)
        self.assertIn("function locatePosterTitle(direction = 1)", js_body)
        self.assertIn("page: Math.floor(order / posterPageSize) + 1", js_body)
        self.assertIn("card.dataset.itemTitle = item.name || ''", js_body)
        self.assertIn("scrollIntoView({ behavior: 'smooth', block: 'center'", js_body)
        self.assertIn('id="embyPosterPauseButton"', body)
        self.assertIn("扫描中可暂停，先补全已找到结果", body)
        self.assertIn("切换页面后保留本次扫描和预览", body)
        self.assertIn("继续扫描剩余媒体", body)
        self.assertIn("activePosterListController.abort()", js_body)
        self.assertIn("query.set('scan_limit', '2000')", js_body)
        self.assertIn("扫描已暂停，可先补全已找到的", js_body)
        self.assertIn("暂停生成", js_body)
        self.assertIn("继续生成预览", js_body)
        self.assertIn("activeBatchPreviewController.abort()", js_body)
        self.assertIn("批量预览已暂停", js_body)
        self.assertIn("payload.code !== 'poster_wait'", js_body)
        self.assertIn("海报保护暂时暂停，等待冷却后继续", js_body)
        self.assertIn("预计 ${new Date(pauseRetryAt * 1000).toLocaleString()} 后可重试", js_body)
        self.assertIn("signal: previewController?.signal || null", js_body)
        self.assertIn("fastMode: true", js_body)
        self.assertIn("fast_mode: Boolean(fastMode)", js_body)
        self.assertIn("const batchPreviewConcurrency = 1", js_body)
        self.assertIn("按配置间隔生成预览", js_body)
        self.assertIn("await Promise.all(Array.from({ length: workerCount }", js_body)
        self.assertIn("window.sessionStorage.setItem(posterStateStorageKey", js_body)
        self.assertIn("restorePosterState()", js_body)
        self.assertIn("window.addEventListener('pagehide', () => {", js_body)
        self.assertIn("页面切换时扫描已暂停", js_body)
        self.assertIn("snapshot: () => ({", js_body)
        self.assertIn("previewUnplayable", js_body)
        self.assertIn("error.deletable = Boolean(payload.deletable)", js_body)
        self.assertEqual(js_body.count("loadPosterItems(true, true);"), 1)

    def test_poster_delete_allows_movie(self):
        runtime = {
            "base_url": "http://emby",
            "api_key": "key",
            "user_id": "user-1",
            "emby_cfg": {},
        }
        with patch.object(app_module, "load_config", return_value={"drama_calendar": {"emby_gap_fill": {}}}) as load_config, \
             patch.object(app_module, "_resolve_emby_poster_api_runtime", return_value=(runtime, "")), \
             patch.object(app_module, "_emby_fetch_poster_item_detail", return_value=({"Id": "movie-1", "Name": "坏文件", "Type": "Movie"}, "")), \
             patch.object(app_module, "_delete_emby_version_via_emby", return_value=(True, "")) as delete_mock:
            response = self.client.post("/api/emby/poster/delete", json={"item_id": "movie-1"})

        self.assertEqual(response.status_code, 200)
        self.assertTrue(response.get_json().get("success"))
        load_config.assert_called_once()
        delete_mock.assert_called_once_with(
            {"drama_calendar": {"emby_gap_fill": {}}},
            action="item",
            item_id="movie-1",
        )

    def test_poster_delete_rejects_series(self):
        runtime = {
            "base_url": "http://emby",
            "api_key": "key",
            "user_id": "user-1",
            "emby_cfg": {},
        }
        with patch.object(app_module, "load_config", return_value={}), \
             patch.object(app_module, "_resolve_emby_poster_api_runtime", return_value=(runtime, "")), \
             patch.object(app_module, "_emby_fetch_poster_item_detail", return_value=({"Id": "series-1", "Name": "整部剧", "Type": "Series"}, "")), \
             patch.object(app_module, "_delete_emby_version_via_emby") as delete_mock:
            response = self.client.post("/api/emby/poster/delete", json={"item_id": "series-1"})

        self.assertEqual(response.status_code, 400)
        self.assertFalse(response.get_json().get("success"))
        delete_mock.assert_not_called()


if __name__ == "__main__":
    unittest.main()
