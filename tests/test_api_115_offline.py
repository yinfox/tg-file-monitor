import unittest
from concurrent.futures import TimeoutError as FuturesTimeoutError
from urllib.error import HTTPError
from unittest.mock import patch

import requests

from app import api_115 as api115
from app.api_115 import Client115


class Client115InitializationTestCase(unittest.TestCase):
    def test_broken_stdout_does_not_turn_successful_init_into_failure(self):
        p115_client = object()
        with patch.object(api115, "P115CLIENT_AVAILABLE", True), patch.object(
            api115, "_create_p115_client", return_value=p115_client
        ), patch("sys.stdout.write", side_effect=BrokenPipeError(32, "Broken pipe")):
            client = Client115(cookie="UID=1")
        self.addCleanup(client.session.close)

        self.assertIs(client.p115_client, p115_client)
        self.assertEqual(client.p115_client_init_error, "")

    def test_broken_stdout_does_not_mask_p115_init_error(self):
        with patch.object(api115, "P115CLIENT_AVAILABLE", True), patch.object(
            api115, "_create_p115_client", side_effect=ValueError("invalid cookie")
        ), patch("sys.stdout.write", side_effect=BrokenPipeError(32, "Broken pipe")):
            client = Client115(cookie="UID=1")
        self.addCleanup(client.session.close)

        self.assertIsNone(client.p115_client)
        self.assertEqual(client.p115_client_init_error, "invalid cookie")


class _OfflineP115Client:
    def __init__(self):
        self.calls = []

    def offline_add_url(self, payload):
        self.calls.append(dict(payload))
        return {"state": True, "errno": 0}


class _CloudDownloadP115Client:
    def __init__(self):
        self.calls = []

    def clouddownload_task_add_url(self, payload):
        self.calls.append(dict(payload))
        return {"state": True, "errno": 0}


class _UploadInit405P115Client:
    def __init__(self):
        self.upload_init_calls = []

    def upload_init(self, payload):
        self.upload_init_calls.append(dict(payload))
        raise HTTPError(
            "https://uplb.115.com/4.0/initupload.php",
            405,
            "Method Not Allowed",
            hdrs=None,
            fp=None,
        )


class _CleanupP115Client:
    def __init__(self, first_page):
        self.first_page = list(first_page or [])
        self.fs_files_calls = []
        self.fs_delete_calls = []
        self._called = False

    def fs_files(self, payload):
        self.fs_files_calls.append(dict(payload))
        if not self._called:
            self._called = True
            return {"state": True, "data": list(self.first_page)}
        return {"state": True, "data": []}

    def fs_delete(self, payload):
        self.fs_delete_calls.append(list(payload))
        return {"state": True, "errno": 0}


class _FolderP115Client:
    def __init__(self):
        self.children = {
            "100": [{"cid": "101", "n": "Existing", "is_dir": True}],
            "101": [],
        }
        self.mkdir_calls = []

    def fs_files(self, payload):
        return {"state": True, "data": list(self.children.get(str(payload["cid"]), []))}

    def fs_mkdir(self, name, pid=0):
        self.mkdir_calls.append((name, str(pid)))
        cid = str(200 + len(self.mkdir_calls))
        self.children.setdefault(str(pid), []).append({"cid": cid, "n": name, "is_dir": True})
        self.children[cid] = []
        return {"state": True, "cid": cid}


class _DelayedFolderP115Client:
    """Expose a newly-created folder only after a few directory listings."""

    def __init__(self, visible_after=3):
        self.visible_after = int(visible_after)
        self.list_calls = 0
        self.mkdir_calls = []

    def fs_files(self, payload):
        self.list_calls += 1
        if self.list_calls > self.visible_after:
            return {"state": True, "data": [{"cid": "stable-cid", "n": "New folder", "is_dir": True}]}
        return {"state": True, "data": []}

    def fs_mkdir(self, name, pid=0):
        self.mkdir_calls.append((name, str(pid)))
        return {"state": True, "cid": "transient-cid"}


class _NeverVisibleFolderP115Client:
    def __init__(self):
        self.list_calls = 0

    def fs_files(self, payload):
        self.list_calls += 1
        return {"state": True, "data": []}

    def fs_mkdir(self, name, pid=0):
        return {"state": True, "cid": "transient-cid"}


class _ShareP115Client:
    def __init__(self):
        self.share_snap_calls = []
        self.share_receive_calls = []

    def share_snap(self, payload, **kwargs):
        self.share_snap_calls.append((dict(payload), dict(kwargs)))
        return {
            "state": True,
            "data": {
                "list": [
                    {"file_id": "file-1", "file_name": "Example.mkv", "file_size": 123},
                ]
            },
        }

    def share_receive(self, payload, **kwargs):
        self.share_receive_calls.append((dict(payload), dict(kwargs)))
        return {"state": True, "errno": 0}


class _FakeShareResponse:
    def __init__(self, payload):
        self.payload = payload
        self.text = ""
        self.status_code = 200

    def raise_for_status(self):
        return None

    def json(self):
        return self.payload


class _FakeShare405Response:
    status_code = 405
    text = ""

    def raise_for_status(self):
        raise requests.HTTPError("405 Client Error: Method Not Allowed", response=self)


class Client115OfflineTestCase(unittest.TestCase):
    def test_create_p115_client_falls_back_for_new_signature_without_check_for_relogin(self):
        calls = []

        class NewSignatureP115Client:
            def __init__(self, cookie, **kwargs):
                calls.append((cookie, dict(kwargs)))
                if "check_for_relogin" in kwargs:
                    raise TypeError("__init__() got an unexpected keyword argument 'check_for_relogin'")

        with patch.object(api115, "P115CLIENT_AVAILABLE", True), patch.object(
            api115,
            "P115Client",
            NewSignatureP115Client,
        ):
            client = api115._create_p115_client("UID=1")

        self.assertIsInstance(client, NewSignatureP115Client)
        self.assertEqual(
            calls,
            [
                ("UID=1", {"check_for_relogin": False}),
                ("UID=1", {}),
            ],
        )

    def test_upload_chain_reports_p115_client_init_error(self):
        with patch.object(api115, "P115CLIENT_AVAILABLE", True), patch.object(
            api115,
            "P115Client",
            side_effect=RuntimeError("constructor failed"),
        ):
            client = Client115(cookie="UID=1")

        result = client.test_upload_chain()

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("error"), "P115CLIENT_NOT_AVAILABLE")
        self.assertIn("constructor failed", result.get("message", ""))
        self.assertEqual(result.get("init_error"), "constructor failed")

    def test_receive_offline_link_adds_ed2k_to_target_cid(self):
        client = Client115(cookie="")
        fake = _OfflineP115Client()
        client.p115_client = fake
        ed2k = "ed2k://|file|Example.mkv|123456|ABCDEF1234567890ABCDEF1234567890|/"

        result = client.receive_offline_link(ed2k, target_cid="U_1_123456")

        self.assertTrue(result.get("success"))
        self.assertEqual(fake.calls, [{"url": ed2k, "wp_path_id": "123456"}])

    def test_receive_offline_link_supports_current_clouddownload_method(self):
        client = Client115(cookie="")
        fake = _CloudDownloadP115Client()
        client.p115_client = fake
        ed2k = "ed2k://|file|Example.iso|123456|ABCDEF1234567890ABCDEF1234567890|/"

        result = client.receive_offline_link(ed2k, target_cid="U_1_654321")

        self.assertTrue(result.get("success"))
        self.assertEqual(fake.calls, [{"url": ed2k, "wp_path_id": "654321"}])

    def test_receive_offline_link_passes_real_network_timeout_to_current_client(self):
        class TimeoutAwareClient:
            def __init__(self):
                self.calls = []

            def clouddownload_task_add_url(self, payload, **kwargs):
                self.calls.append((dict(payload), dict(kwargs)))
                return {"state": True, "errno": 0}

        client = Client115(cookie="")
        fake = TimeoutAwareClient()
        client.p115_client = fake

        result = client.receive_offline_link("ed2k://|file|Example.mkv|1|HASH|/", target_cid="123")

        self.assertTrue(result.get("success"))
        self.assertEqual(fake.calls[0][1]["timeout"], api115._P115_API_CALL_TIMEOUT_SECONDS)

    def test_receive_offline_link_extracts_nested_115_error(self):
        class DuplicateOfflineClient:
            def offline_add_url(self, payload):
                return {
                    "state": False,
                    "errno": 0,
                    "errorcode": 10008,
                    "data": {"state": False, "error_msg": "任务已存在，请勿输入重复的链接地址"},
                }

        client = Client115(cookie="")
        client.p115_client = DuplicateOfflineClient()

        result = client.receive_offline_link("ed2k://|file|Example.mkv|1|HASH|/")

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("message"), "任务已存在，请勿输入重复的链接地址")
        self.assertEqual(result.get("error_code"), 10008)
        self.assertNotIn("{'", result.get("message", ""))

    def test_ensure_folder_path_reuses_existing_and_creates_missing_levels(self):
        client = Client115(cookie="")
        fake = _FolderP115Client()
        client.p115_client = fake

        result = client.ensure_folder_path("U_1_100", ["Existing", "Season 01"])

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("cid"), "201")
        self.assertEqual(fake.mkdir_calls, [("Season 01", "101")])

    def test_list_folder_items_propagates_explicit_upstream_failures(self):
        responses = [
            {"state": False, "errno": 0, "error": "目录读取失败"},
            {"state": True, "errno": 10014, "error": "云端目录不存在，请恢复后重新上传。"},
            {
                "state": True,
                "data": {"state": False, "errno": 10014, "error_msg": "云端目录不存在，请恢复后重新上传。"},
            },
        ]

        for response in responses:
            with self.subTest(response=response):
                client = Client115(cookie="")

                class FailedListClient:
                    def fs_files(self, payload):
                        return dict(response)

                client.p115_client = FailedListClient()
                result = client.list_folder_items("dead-cid")

                self.assertFalse(result.get("success"))
                self.assertEqual(result.get("error"), "FS_FILES_FAILED")
                self.assertEqual(result.get("items"), [])
                self.assertIs(result.get("response", {}).get("state"), response.get("state"))
                expected_errno = response.get("errno") or (response.get("data") or {}).get("errno")
                if expected_errno:
                    self.assertEqual(result.get("error_code"), expected_errno)
                    self.assertIn("云端目录不存在", result.get("message", ""))

    def test_ensure_folder_path_waits_for_listed_stable_cid(self):
        client = Client115(cookie="")
        fake = _DelayedFolderP115Client(visible_after=3)
        client.p115_client = fake

        with patch.object(api115, "_P115_FOLDER_CONFIRM_ATTEMPTS", 4), patch.object(
            api115.time, "sleep"
        ) as sleep_mock:
            result = client.ensure_folder_path("123", ["New folder"])

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("cid"), "stable-cid")
        self.assertNotEqual(result.get("cid"), "transient-cid")
        self.assertEqual(fake.mkdir_calls, [("New folder", "123")])
        self.assertEqual(sleep_mock.call_count, 2)

    def test_ensure_folder_path_rejects_unconfirmed_transient_cid(self):
        client = Client115(cookie="")
        fake = _NeverVisibleFolderP115Client()
        client.p115_client = fake

        with patch.object(api115, "_P115_FOLDER_CONFIRM_ATTEMPTS", 3), patch.object(
            api115, "_P115_FOLDER_CONFIRM_DELAY_SECONDS", 0
        ):
            result = client.ensure_folder_path("123", ["New folder"])

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("error"), "FS_MKDIR_CONFIRM_TIMEOUT")
        self.assertNotEqual(result.get("cid"), "transient-cid")
        self.assertEqual(result.get("cid"), "123")
        self.assertEqual(fake.list_calls, 4)

    def test_check_file_exists_tries_upload_init_when_credentials_timeout(self):
        client = Client115(cookie="UID=1")
        client.p115_client = object()

        with patch.object(
            client,
            "_resolve_upload_credentials",
            return_value={
                "user_id": "",
                "user_key": "",
                "credential_source": "upload_key",
                "last_credential_error": {
                    "state": False,
                    "error": "upload_key timeout after 30s",
                    "exception_type": "TimeoutError",
                },
            },
        ), patch.object(
            client,
            "_run_upload_init_with_credentials",
            return_value={"status": 2, "state": True, "reuse": True, "data": {"file_id": "fid-1"}},
        ) as init_mock:
            result = client.check_file_exists(
                "abcdef1234567890abcdef1234567890abcdef12",
                123,
                "example.mkv",
                target="U_1_123",
                file_path="/tmp/example.mkv",
            )

        self.assertTrue(result.get("success"))
        self.assertTrue(result.get("already_exists"))
        self.assertEqual(result.get("credential_warning"), "upload_key timeout after 30s")
        self.assertEqual(init_mock.call_args.kwargs["user_key"], "")

    def test_check_file_exists_retries_legacy_upload_init_when_upload_init_returns_405(self):
        client = Client115(cookie="UID=1")
        fake = _UploadInit405P115Client()
        client.p115_client = fake

        with patch.object(
            client,
            "_resolve_upload_credentials",
            return_value={
                "user_id": "1",
                "user_key": "user-key",
                "credential_source": "upload_key",
                "last_credential_error": {"state": True},
            },
        ), patch.object(
            client,
            "_call_p115_legacy_upload_init",
            return_value={"status": 2, "state": True, "reuse": True, "data": {"file_id": "fid-1"}},
        ) as legacy_mock:
            result = client.check_file_exists(
                "abcdef1234567890abcdef1234567890abcdef12",
                123,
                "example.mkv",
                target="U_1_123",
                file_path="/tmp/example.mkv",
            )

        self.assertTrue(result.get("success"))
        self.assertTrue(result.get("already_exists"))
        self.assertEqual(fake.upload_init_calls[0]["userkey"], "user-key")
        legacy_mock.assert_called_once()

    def test_check_file_exists_reports_upload_init_restricted_when_upload_init_405_persists(self):
        client = Client115(cookie="UID=1")
        client.p115_client = _UploadInit405P115Client()

        with patch.object(
            client,
            "_resolve_upload_credentials",
            return_value={
                "user_id": "1",
                "user_key": "user-key",
                "credential_source": "upload_key",
                "last_credential_error": {"state": True},
            },
        ), patch.object(
            client,
            "_call_p115_legacy_upload_init",
            side_effect=HTTPError(
                "https://uplb.115.com/3.0/initupload.php",
                405,
                "Method Not Allowed",
                hdrs=None,
                fp=None,
            ),
        ):
            result = client.check_file_exists(
                "abcdef1234567890abcdef1234567890abcdef12",
                123,
                "example.mkv",
                target="U_1_123",
                file_path="/tmp/example.mkv",
            )

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("error"), "UPLOAD_INIT_RESTRICTED")
        self.assertIn("405", result.get("message", ""))
        self.assertIn("上传凭证", result.get("message", ""))

    def test_upload_chain_retries_legacy_upload_init_when_upload_init_returns_405(self):
        client = Client115(cookie="UID=1")
        fake = _UploadInit405P115Client()
        client.p115_client = fake

        with patch.object(
            client,
            "_resolve_upload_credentials",
            return_value={
                "user_id": "1",
                "user_key": "user-key",
                "credential_source": "upload_key",
                "last_credential_error": {"state": True},
            },
        ), patch.object(
            client,
            "_call_p115_legacy_upload_init",
            return_value={"status": 1, "state": True, "reuse": False, "data": {}},
        ) as legacy_mock:
            result = client.test_upload_chain(target="U_1_123")

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("credential_source"), "upload_key")
        self.assertEqual(result.get("init_status"), 1)
        self.assertEqual(fake.upload_init_calls[0]["userkey"], "user-key")
        legacy_mock.assert_called_once()

    def test_upload_chain_reports_upload_init_restricted_when_upload_init_405_persists(self):
        client = Client115(cookie="UID=1")
        client.p115_client = _UploadInit405P115Client()

        with patch.object(
            client,
            "_resolve_upload_credentials",
            return_value={
                "user_id": "1",
                "user_key": "user-key",
                "credential_source": "upload_key",
                "last_credential_error": {"state": True},
            },
        ), patch.object(
            client,
            "_call_p115_legacy_upload_init",
            side_effect=HTTPError(
                "https://uplb.115.com/3.0/initupload.php",
                405,
                "Method Not Allowed",
                hdrs=None,
                fp=None,
            ),
        ):
            result = client.test_upload_chain(target="U_1_123")

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("error"), "UPLOAD_INIT_RESTRICTED")
        self.assertIn("405", result.get("message", ""))
        self.assertIn("上传凭证", result.get("message", ""))

    def test_cleanup_folder_deletes_only_files_by_default(self):
        client = Client115(cookie="")
        fake = _CleanupP115Client(
            first_page=[
                {"fid": "f-1", "n": "movie.mkv", "s": 123},
                {"cid": "d-1", "n": "Season 1"},
            ]
        )
        client.p115_client = fake

        result = client.cleanup_folder("U_1_123", include_dirs=False)

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("deleted_count"), 1)
        self.assertEqual(result.get("listed_total"), 2)
        self.assertEqual(fake.fs_delete_calls, [["f-1"]])

    def test_cleanup_folder_can_delete_dirs_when_enabled(self):
        client = Client115(cookie="")
        fake = _CleanupP115Client(
            first_page=[
                {"fid": "f-1", "n": "movie.mkv", "s": 123},
                {"cid": "d-1", "n": "Season 1"},
            ]
        )
        client.p115_client = fake

        result = client.cleanup_folder("123", include_dirs=True)

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("deleted_count"), 2)
        self.assertEqual(fake.fs_delete_calls, [["f-1", "d-1"]])

    def test_cleanup_folder_rejects_root_cid(self):
        client = Client115(cookie="")
        fake = _CleanupP115Client(first_page=[{"fid": "f-1", "n": "movie.mkv"}])
        client.p115_client = fake

        result = client.cleanup_folder("0")

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("error"), "INVALID_TARGET_CID")
        self.assertEqual(fake.fs_files_calls, [])
        self.assertEqual(fake.fs_delete_calls, [])

    def test_receive_share_link_passes_timeout_to_p115_share_apis(self):
        client = Client115(cookie="")
        fake = _ShareP115Client()
        client.p115_client = fake

        with patch(
            "app.api_115.share_extract_payload",
            return_value={"share_code": "share-code", "receive_code": "abcd"},
        ), patch("app.api_115._P115SerializedOperation") as lock_mock:
            result = client.receive_share_link(
                "https://115.com/s/share-code?password=abcd",
                target_cid="123",
                accept_all=True,
                api_timeout_seconds=77,
            )

        self.assertTrue(result.get("success"))
        self.assertEqual(fake.share_snap_calls[0][1].get("timeout"), 77)
        self.assertEqual(fake.share_receive_calls[0][1].get("timeout"), 77)
        self.assertEqual(fake.share_receive_calls[0][0].get("cid"), "123")
        lock_mock.assert_not_called()

    def test_inspect_share_link_reads_items_without_receiving(self):
        client = Client115(cookie="")
        fake = _ShareP115Client()
        client.p115_client = fake

        with patch(
            "app.api_115.share_extract_payload",
            return_value={"share_code": "share-code", "receive_code": "abcd"},
        ):
            result = client.inspect_share_link(
                "https://115cdn.com/s/share-code?password=abcd",
                list_limit=8,
                api_timeout_seconds=15,
            )

        self.assertTrue(result.get("success"))
        self.assertEqual(result.get("items")[0].get("name"), "Example.mkv")
        self.assertEqual(fake.share_snap_calls[0][0].get("limit"), 8)
        self.assertEqual(fake.share_snap_calls[0][1].get("timeout"), 15)
        self.assertEqual(fake.share_receive_calls, [])

    def test_inspect_share_link_reports_share_snap_failure_payload(self):
        class FailingShareClient(_ShareP115Client):
            def share_snap(self, payload, **kwargs):
                self.share_snap_calls.append((dict(payload), dict(kwargs)))
                return {"state": False, "error": "参数错误。", "errno": 990002}

        client = Client115(cookie="")
        fake = FailingShareClient()
        client.p115_client = fake

        with patch(
            "app.api_115.share_extract_payload",
            return_value={"share_code": "share-code", "receive_code": "abcd"},
        ):
            result = client.inspect_share_link(
                "https://115cdn.com/s/share-code?password=abcd",
                api_timeout_seconds=15,
            )

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("error"), "SHARE_SNAP_FAILED")
        self.assertIn("参数错误", result.get("message") or "")
        self.assertEqual(result.get("response", {}).get("errno"), 990002)
        self.assertEqual(fake.share_receive_calls, [])

    def test_receive_share_link_reports_share_receive_timeout_from_wrapper(self):
        client = Client115(cookie="")
        fake = _ShareP115Client()
        client.p115_client = fake
        calls = []

        def fake_call_with_timeout(method, timeout_seconds=None):
            calls.append(timeout_seconds)
            if len(calls) == 1:
                return method()
            raise FuturesTimeoutError()

        with patch(
            "app.api_115.share_extract_payload",
            return_value={"share_code": "share-code", "receive_code": "abcd"},
        ), patch.object(client, "_call_p115_with_timeout", side_effect=fake_call_with_timeout):
            result = client.receive_share_link(
                "https://115.com/s/share-code?password=abcd",
                target_cid="123",
                accept_all=True,
                api_timeout_seconds=12,
            )

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("error"), "SHARE_RECEIVE_TIMEOUT")
        self.assertEqual(calls, [12, 12])

    def test_receive_share_link_retries_direct_webapi_when_share_snap_returns_405(self):
        class ShareSnap405Client(_ShareP115Client):
            def share_snap(self, payload, **kwargs):
                self.share_snap_calls.append((dict(payload), dict(kwargs)))
                raise HTTPError(
                    "https://webapi.115.com/share/snap",
                    405,
                    "Method Not Allowed",
                    hdrs=None,
                    fp=None,
                )

        class FakeSession:
            def __init__(self):
                self.calls = []

            def request(self, method, url, **kwargs):
                self.calls.append((method, url, dict(kwargs)))
                return _FakeShareResponse({
                    "state": True,
                    "data": {
                        "list": [
                            {"cid": "dir-1", "n": "Season 1", "file_size": 123},
                        ],
                    },
                })

        client = Client115(cookie="")
        fake = ShareSnap405Client()
        session = FakeSession()
        client.p115_client = fake
        client.session = session

        with patch(
            "app.api_115.share_extract_payload",
            return_value={"share_code": "share-code", "receive_code": "abcd"},
        ):
            result = client.receive_share_link(
                "https://115cdn.com/s/share-code?password=abcd",
                target_cid="123",
                accept_all=True,
                api_timeout_seconds=12,
            )

        self.assertTrue(result.get("success"))
        self.assertEqual(len(session.calls), 1)
        self.assertEqual(session.calls[0][0], "GET")
        self.assertEqual(session.calls[0][2]["params"]["share_code"], "share-code")
        self.assertEqual(session.calls[0][2]["timeout"], 12)
        self.assertEqual(fake.share_receive_calls[0][0].get("file_id"), "dir-1")

    def test_receive_share_link_retries_share_snap_on_timeout_then_succeeds(self):
        """分享列表读取超时属于抖动，应自动重试而不是直接报失败让用户重发链接。"""

        class FlakySnapClient(_ShareP115Client):
            def share_snap(self, payload, **kwargs):
                self.share_snap_calls.append((dict(payload), dict(kwargs)))
                if len(self.share_snap_calls) == 1:
                    raise FuturesTimeoutError("timed out")
                return {
                    "state": True,
                    "data": {"list": [{"file_id": "file-1", "file_name": "Example.mkv", "file_size": 123}]},
                }

        client = Client115(cookie="")
        fake = FlakySnapClient()
        client.p115_client = fake

        with patch(
            "app.api_115.share_extract_payload",
            return_value={"share_code": "share-code", "receive_code": "abcd"},
        ), patch("app.api_115.time.sleep") as sleep_mock:
            result = client.receive_share_link(
                "https://115.com/s/share-code?password=abcd",
                target_cid="123",
                accept_all=True,
                api_timeout_seconds=12,
            )

        self.assertTrue(result.get("success"))
        self.assertEqual(len(fake.share_snap_calls), 2)
        sleep_mock.assert_called_once()

    def test_receive_share_link_share_snap_timeout_reports_retry_count(self):
        class AlwaysTimeoutSnapClient(_ShareP115Client):
            def share_snap(self, payload, **kwargs):
                self.share_snap_calls.append((dict(payload), dict(kwargs)))
                raise FuturesTimeoutError("timed out")

        client = Client115(cookie="")
        fake = AlwaysTimeoutSnapClient()
        client.p115_client = fake

        with patch(
            "app.api_115.share_extract_payload",
            return_value={"share_code": "share-code", "receive_code": "abcd"},
        ), patch("app.api_115.time.sleep"):
            result = client.receive_share_link(
                "https://115.com/s/share-code?password=abcd",
                target_cid="123",
                accept_all=True,
                api_timeout_seconds=12,
                share_snap_max_attempts=3,
            )

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("error"), "SHARE_SNAP_TIMEOUT")
        self.assertIn("已自动重试2次", result.get("message") or "")
        self.assertEqual(len(fake.share_snap_calls), 3)
        self.assertEqual(fake.share_receive_calls, [])

    def test_receive_share_link_share_snap_business_error_never_retries(self):
        """业务失败（如提取码错误抛异常）不重试，避免无谓拖延。"""

        class BusinessErrorSnapClient(_ShareP115Client):
            def share_snap(self, payload, **kwargs):
                self.share_snap_calls.append((dict(payload), dict(kwargs)))
                raise ValueError("提取码错误")

        client = Client115(cookie="")
        fake = BusinessErrorSnapClient()
        client.p115_client = fake

        with patch(
            "app.api_115.share_extract_payload",
            return_value={"share_code": "share-code", "receive_code": "abcd"},
        ), patch("app.api_115.time.sleep") as sleep_mock:
            result = client.receive_share_link(
                "https://115.com/s/share-code?password=abcd",
                target_cid="123",
                accept_all=True,
                api_timeout_seconds=12,
            )

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("error"), "SHARE_SNAP_FAILED")
        self.assertEqual(len(fake.share_snap_calls), 1)
        sleep_mock.assert_not_called()

    def test_receive_share_link_share_snap_max_attempts_one_disables_retry(self):
        class AlwaysTimeoutSnapClient(_ShareP115Client):
            def share_snap(self, payload, **kwargs):
                self.share_snap_calls.append((dict(payload), dict(kwargs)))
                raise FuturesTimeoutError("timed out")

        client = Client115(cookie="")
        fake = AlwaysTimeoutSnapClient()
        client.p115_client = fake

        with patch(
            "app.api_115.share_extract_payload",
            return_value={"share_code": "share-code", "receive_code": "abcd"},
        ), patch("app.api_115.time.sleep") as sleep_mock:
            result = client.receive_share_link(
                "https://115.com/s/share-code?password=abcd",
                target_cid="123",
                accept_all=True,
                api_timeout_seconds=12,
                share_snap_max_attempts=1,
            )

        self.assertFalse(result.get("success"))
        self.assertEqual(result.get("error"), "SHARE_SNAP_TIMEOUT")
        self.assertNotIn("已自动重试", result.get("message") or "")
        self.assertEqual(len(fake.share_snap_calls), 1)
        sleep_mock.assert_not_called()

    def test_receive_share_link_resets_session_when_direct_webapi_also_returns_405_once(self):
        class ShareSnap405Client(_ShareP115Client):
            def share_snap(self, payload, **kwargs):
                self.share_snap_calls.append((dict(payload), dict(kwargs)))
                raise HTTPError(
                    "https://webapi.115.com/share/snap",
                    405,
                    "Method Not Allowed",
                    hdrs=None,
                    fp=None,
                )

        class FakeSession:
            def __init__(self, response):
                self.response = response
                self.calls = []
                self.closed = False

            def request(self, method, url, **kwargs):
                self.calls.append((method, url, dict(kwargs)))
                return self.response

            def close(self):
                self.closed = True

        old_session = FakeSession(_FakeShare405Response())
        new_session = FakeSession(_FakeShareResponse({
            "state": True,
            "data": {
                "list": [
                    {"cid": "dir-1", "n": "Season 1", "file_size": 123},
                ],
            },
        }))

        client = Client115(cookie="UID=1")
        fake = ShareSnap405Client()
        client.p115_client = fake
        client.session = old_session

        with patch.object(client, "_make_requests_session", return_value=new_session), patch(
            "app.api_115.share_extract_payload",
            return_value={"share_code": "share-code", "receive_code": "abcd"},
        ):
            result = client.receive_share_link(
                "https://115cdn.com/s/share-code?password=abcd",
                target_cid="123",
                accept_all=True,
                api_timeout_seconds=12,
            )

        self.assertTrue(result.get("success"))
        self.assertTrue(old_session.closed)
        self.assertIs(client.session, new_session)
        self.assertEqual(len(old_session.calls), 1)
        self.assertEqual(len(new_session.calls), 1)
        self.assertEqual(new_session.calls[0][2]["params"]["share_code"], "share-code")
        self.assertEqual(fake.share_receive_calls[0][0].get("file_id"), "dir-1")


if __name__ == "__main__":
    unittest.main()


class TestApi115ShareHardening(unittest.TestCase):
    def _make_client(self, fake):
        client = Client115.__new__(Client115)
        client.p115_client = fake
        client.session = unittest.mock.MagicMock()
        client._fs_files_cooldown_until = 0.0
        return client

    def test_receive_share_link_paginates_past_200_and_batches_receive(self):
        class PagedFake:
            def __init__(self):
                self.snap_offsets = []
                self.receive_batches = []

            def share_snap(self, payload, timeout=None):
                off = payload["offset"]
                self.snap_offsets.append(off)
                if off == 0:
                    return {
                        "state": True,
                        "data": {
                            "count": 250,
                            "list": [{"file_id": str(i), "file_name": f"f{i}.mp4"} for i in range(200)],
                        },
                    }
                return {
                    "state": True,
                    "data": {
                        "count": 250,
                        "list": [{"file_id": str(i), "file_name": f"f{i}.mp4"} for i in range(200, 250)],
                    },
                }

            def share_receive(self, payload, timeout=None):
                self.receive_batches.append(payload["file_id"].split(","))
                return {"state": True}

        fake = PagedFake()
        client = self._make_client(fake)
        res = client.receive_share_link(
            "https://115cdn.com/s/sw3test?password=abcd",
            target_cid="123",
            accept_all=True,
        )
        self.assertTrue(res["success"])
        self.assertEqual(fake.snap_offsets, [0, 200])
        self.assertEqual([len(b) for b in fake.receive_batches], [100, 100, 50])
        self.assertEqual(len(res["file_ids"]), 250)

    def test_receive_share_link_detects_error_even_without_state_false(self):
        class ErrFake:
            def share_snap(self, payload, timeout=None):
                return {"state": True, "data": {"count": 1, "list": [{"file_id": "1", "file_name": "a.mp4"}]}}

            def share_receive(self, payload, timeout=None):
                return {"errno": 4100020, "error": "接收失败"}

        client = self._make_client(ErrFake())
        res = client.receive_share_link("https://115cdn.com/s/sw3test?password=abcd", accept_all=True)
        self.assertFalse(res["success"])
        self.assertEqual(res["error"], "SHARE_RECEIVE_FAILED")
        self.assertIn("接收失败", res["message"])

    def test_receive_share_link_works_without_share_extract_payload_helper(self):
        class SimpleFake:
            def share_snap(self, payload, timeout=None):
                return {"state": True, "data": {"count": 1, "list": [{"file_id": "1", "file_name": "a.mp4"}]}}

            def share_receive(self, payload, timeout=None):
                return {"state": True}

        client = self._make_client(SimpleFake())
        with unittest.mock.patch("app.api_115.share_extract_payload", None):
            res = client.receive_share_link("https://115cdn.com/s/sw3fallback?password=abcd")
        self.assertTrue(res["success"])

    def test_receive_share_link_aborts_on_duplicate_snap_page(self):
        class DupFake:
            def share_snap(self, payload, timeout=None):
                return {
                    "state": True,
                    "data": {
                        "count": 400,
                        "list": [{"file_id": str(i), "file_name": f"f{i}.mp4"} for i in range(200)],
                    },
                }

            def share_receive(self, payload, timeout=None):
                raise AssertionError("should not call share_receive")

        client = self._make_client(DupFake())
        res = client.receive_share_link("https://115cdn.com/s/sw3dup?password=abcd", accept_all=True)
        self.assertFalse(res["success"])
        self.assertEqual(res["error"], "SHARE_SNAP_FAILED")
        self.assertIn("重复", res["message"])


    def test_share_snap_disables_internal_urllib3_retries_and_caps_timeout(self):
        captured = []

        class RecordingFake:
            def share_snap(self, payload, timeout=None, retries=None):
                captured.append((timeout, retries))
                return {"state": True, "data": {"count": 1, "list": [{"file_id": "1", "file_name": "a.mp4"}]}}

            def share_receive(self, payload, timeout=None, retries=None):
                captured.append(("recv", timeout, retries))
                return {"state": True}

        client = self._make_client(RecordingFake())
        res = client.receive_share_link(
            "https://115cdn.com/s/sw3noretry?password=abcd",
            api_timeout_seconds=30,
        )
        self.assertTrue(res["success"])
        self.assertEqual(captured[0], (15, False))
        self.assertEqual(captured[1], ("recv", 30, False))
