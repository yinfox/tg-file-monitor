import io
import json
import os
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import Mock, patch

from PIL import Image

import app.app as app_module
from app import pinyin_lite, play_proxy, poster_vision


class MemoryAndVisionTestCase(unittest.TestCase):
    def test_pinyin_lite_basic_and_surname_variants(self):
        self.assertEqual(pinyin_lite.char_pinyin("周"), "zhou")
        self.assertEqual(pinyin_lite.lazy_pinyin_lite("林黛玉"), ["lin", "dai", "yu"])
        keys = pinyin_lite.candidate_pinyin_keys("曾小贤")
        self.assertEqual(keys, {"cengxiaoxian", "cxx", "zengxiaoxian", "zxx"})
        self.assertEqual(app_module._candidate_chinese_pinyin_keys("曾小贤"), keys)
        self.assertEqual(app_module._candidate_chinese_pinyin_keys(""), set())

    def test_poster_vision_fallback_and_app_subprocess_scoring(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            img_path = os.path.join(tmpdir, "sample.jpg")
            img = Image.new("RGB", (320, 480), color=(110, 140, 180))
            img.save(img_path, format="JPEG")

            fb = poster_vision.score_poster_candidate_fallback(img_path)
            self.assertGreaterEqual(fb["score"], 0.0)
            self.assertEqual(fb["face_count"], 0)
            self.assertEqual(fb["person_count"], 0)

            fake_stdout = json.dumps({
                "score": 11520.5,
                "face_count": 1,
                "person_count": 0,
                "quality_score": 68.5,
                "selection_label": "检测到 1 张人脸",
            })
            completed = subprocess.CompletedProcess(args=[], returncode=0, stdout=fake_stdout, stderr="")
            with patch.object(app_module.subprocess, "run", return_value=completed) as run_mock:
                scored = app_module._emby_score_poster_candidate(img_path)
            run_mock.assert_called_once()
            self.assertEqual(scored["face_count"], 1)
            self.assertEqual(scored["score"], 11520.5)
            self.assertIn("人脸", scored["selection_label"])

            # Non-zero exit falls back cleanly to PIL scorer.
            bad_proc = subprocess.CompletedProcess(args=[], returncode=1, stdout="", stderr="err")
            with patch.object(app_module.subprocess, "run", return_value=bad_proc):
                fallback_scored = app_module._emby_score_poster_candidate(img_path)
            self.assertEqual(fallback_scored["face_count"], 0)
            self.assertIn("画质较优", fallback_scored["selection_label"])

    def test_poster_vision_opencv_face_scoring_with_mock_cv2(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            img_path = os.path.join(tmpdir, "face.jpg")
            Image.new("RGB", (400, 600), color=(128, 128, 128)).save(img_path, format="JPEG")

            class _FakeArr:
                size = 400 * 600 * 3
                shape = (600, 400, 3)

                def mean(self):
                    return 128.0

                def std(self):
                    return 48.0

                def var(self):
                    return 320.0

                def __getitem__(self, item):
                    return self

            class _FakeCascade:
                def __init__(self, path):
                    self.path = path

                def empty(self):
                    return False

                def detectMultiScale(self, *args, **kwargs):
                    if "frontalface" in self.path:
                        return [(120, 180, 160, 160)]
                    return []

            class _FakeHOG:
                def setSVMDetector(self, detector):
                    pass

                def detectMultiScale(self, *args, **kwargs):
                    return ([], [])

            fake_cv2 = types.SimpleNamespace(
                COLOR_BGR2GRAY=1,
                COLOR_BGR2HSV=2,
                CV_64F=3,
                data=types.SimpleNamespace(haarcascades="/fake/haarcascades"),
                imread=lambda p: _FakeArr(),
                cvtColor=lambda img, code: _FakeArr(),
                Laplacian=lambda gray, ddepth: _FakeArr(),
                flip=lambda gray, mode: gray,
                CascadeClassifier=_FakeCascade,
                HOGDescriptor=_FakeHOG,
                HOGDescriptor_getDefaultPeopleDetector=lambda: [],
            )
            with patch.dict(sys.modules, {"cv2": fake_cv2}), \
                 patch.object(poster_vision, "_FACE_DETECTOR", None), \
                 patch.object(poster_vision, "_PROFILE_FACE_DETECTOR", None), \
                 patch.object(poster_vision, "_PERSON_DETECTOR", None):
                res = poster_vision.score_poster_candidate_opencv(img_path)

            self.assertEqual(res["face_count"], 1)
            self.assertGreater(res["score"], 10000.0)
            self.assertEqual(res["selection_label"], "检测到 1 张人脸")

    def test_play_proxy_caches_are_bounded(self):
        cache = play_proxy._TTLCache(max_items=3)
        cache.set("a", 1, 60)
        cache.set("b", 2, 60)
        cache.set("c", 3, 60)
        cache.set("d", 4, 60)
        self.assertIsNone(cache.get("a"))
        self.assertEqual(cache.get("d"), 4)
        self.assertEqual(cache.stats()["entries"], 3)

        acct = play_proxy.PlayAccount123("demo", {"username": "u", "password": "p"})
        self.assertIsInstance(acct._meta_cache, play_proxy._TTLCache)

        with play_proxy._ip_geo_lock:
            original = dict(play_proxy._ip_geo_cache)
            play_proxy._ip_geo_cache.clear()
        try:
            with patch.object(play_proxy, "_IP_GEO_MAX_ITEMS", 2), \
                 patch.object(play_proxy.requests, "post", side_effect=RuntimeError("offline")):
                play_proxy.resolve_ip_geo(["1.1.1.1", "8.8.8.8", "9.9.9.9"])
            with play_proxy._ip_geo_lock:
                self.assertLessEqual(len(play_proxy._ip_geo_cache), 2)
        finally:
            with play_proxy._ip_geo_lock:
                play_proxy._ip_geo_cache.clear()
                play_proxy._ip_geo_cache.update(original)

    def test_tmdb_cache_compaction_and_limit(self):
        self.assertEqual(app_module._TMDB_TV_DETAIL_CACHE_MAX_ITEMS, 8192)
        tv_compact = app_module._compact_tmdb_tv_detail({
            "id": 100,
            "name": "测试剧",
            "original_name": "Test Show",
            "first_air_date": "2025-01-01",
            "last_air_date": "2025-03-01",
            "poster_path": "/p.jpg",
            "number_of_seasons": 1,
            "overview": "very long unused overview",
            "credits": {"cast": ["huge list"]},
            "seasons": [{"season_number": 1, "air_date": "2025-01-01", "episode_count": 12, "poster_path": "/s1.jpg", "overview": "drop"}],
        })
        self.assertNotIn("credits", tv_compact)
        self.assertNotIn("overview", tv_compact)
        self.assertEqual(tv_compact["seasons"][0], {
            "season_number": 1,
            "air_date": "2025-01-01",
            "episode_count": 12,
            "poster_path": "/s1.jpg",
        })

        season_compact = app_module._compact_tmdb_tv_season_detail({
            "id": 200,
            "season_number": 1,
            "air_date": "2025-01-01",
            "poster_path": "/s1.jpg",
            "episodes": [{
                "episode_number": 1,
                "air_date": "2025-01-01",
                "name": "第1集",
                "runtime": 45,
                "guest_stars": [{"name": "huge"}],
                "crew": [{"name": "huge"}],
                "overview": "drop",
            }],
        })
        self.assertEqual(season_compact["episodes"][0], {
            "episode_number": 1,
            "air_date": "2025-01-01",
            "name": "第1集",
            "runtime": 45,
        })

    def test_lazy_attribute_resolution_and_memory_release(self):
        self.assertTrue(callable(app_module.TelegramClient))
        self.assertTrue(issubclass(app_module.PhoneCodeInvalidError, Exception))
        self.assertTrue(issubclass(app_module.PhoneCodeExpiredError, Exception))
        self.assertTrue(issubclass(app_module.SessionPasswordNeededError, Exception))
        self.assertTrue(hasattr(app_module.downloader, "download_task"))
        app_module._release_python_memory()


if __name__ == "__main__":
    unittest.main()
