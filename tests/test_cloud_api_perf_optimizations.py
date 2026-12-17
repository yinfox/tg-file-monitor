import threading
import time
from unittest.mock import MagicMock, patch

import pytest
import requests

from app import api_115
from app.api_guangya import ClientGuangya


def test_cloud_clients_mount_sized_http_adapters():
    c115 = api_115.Client115(cookie="")
    cgy = ClientGuangya(access_token="tok")

    assert c115.session.get_adapter("https://api.115.com")._pool_maxsize == 32
    assert cgy.session.get_adapter("https://api.guangyapan.com")._pool_maxsize == 32


def test_parse_sign_check_range_valid_and_invalid():
    assert api_115._parse_sign_check_range("100-255") == (100, 255)
    with pytest.raises(ValueError):
        api_115._parse_sign_check_range("bad")
    with pytest.raises(ValueError):
        api_115._parse_sign_check_range("300-100")


def test_guangya_post_first_available_caches_working_endpoint():
    client = ClientGuangya(access_token="tok")
    calls = []

    def fake_post(path, payload, *, _retry_auth=True):
        calls.append(path)
        if path == "/broken/path":
            resp = MagicMock(status_code=404)
            raise requests.HTTPError("404", response=resp)
        return {"code": 0, "data": []}

    with patch.object(client, "_post", side_effect=fake_post):
        assert client._post_first_available(["/broken/path", "/working/path"], {})["code"] == 0
        assert client._post_first_available(["/broken/path", "/working/path"], {})["code"] == 0
        assert client._post_first_available(["/broken/path", "/working/path"], {})["code"] == 0

    # First call probed /broken/path -> 404 -> /working/path; next two went straight to /working/path
    assert calls == ["/broken/path", "/working/path", "/working/path", "/working/path"]


def test_guangya_concurrent_token_refresh_deduplicates():
    client = ClientGuangya(access_token="old-tok", refresh_token="rt-1")
    refresh_calls = 0

    def fake_requests_post(url, **kwargs):
        nonlocal refresh_calls
        refresh_calls += 1
        time.sleep(0.05)
        resp = MagicMock(status_code=200)
        resp.json.return_value = {"access_token": "new-tok", "refresh_token": "rt-1"}
        return resp

    results = []
    with patch("app.api_guangya.requests.post", side_effect=fake_requests_post):
        threads = [
            threading.Thread(target=lambda: results.append(client._refresh_access_token(failed_token="old-tok")))
            for _ in range(4)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=5)

    assert refresh_calls == 1
    assert client.access_token == "new-tok"
    assert all(ok for ok, _err in results)
