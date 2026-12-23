from pathlib import Path

import app.app as app_mod

ROOT = Path(__file__).resolve().parents[1]
APP_DIR = ROOT / "app"


def test_normalize_public_host_list():
    assert app_mod._normalize_public_host_list("https://Zizhu.922928.de:443/self_service_public, foo.bar:5008; zizhu.922928.de") == [
        "zizhu.922928.de",
        "foo.bar",
    ]
    assert app_mod._normalize_public_host_list(["HTTPS://A.EXAMPLE.COM/", "b.example.com"]) == [
        "a.example.com",
        "b.example.com",
    ]


def test_static_cache_control_policy():
    client = app_mod.app.test_client()
    resp_page_js = client.get("/static/pages/self_service.js?v=test")
    assert resp_page_js.status_code == 200
    cc_page = resp_page_js.headers.get("Cache-Control", "")
    assert "must-revalidate" in cc_page
    assert "immutable" not in cc_page

    resp_vendor = client.get("/static/vendor/bootstrap/js/bootstrap.bundle.min.js?v=test")
    assert resp_vendor.status_code == 200
    assert "immutable" in resp_vendor.headers.get("Cache-Control", "")


def test_public_host_root_redirect(monkeypatch):
    monkeypatch.setattr(
        app_mod,
        "load_config",
        lambda: {
            "self_service_public_enabled": True,
            "self_service_public_hosts": "zizhu.922928.de",
        },
    )
    client = app_mod.app.test_client()

    # Matching Host redirects straight to /self_service_public
    r1 = client.get("/", headers={"Host": "zizhu.922928.de"})
    assert r1.status_code == 302
    assert r1.headers.get("Location", "").endswith("/self_service_public")

    # Matching X-Forwarded-Host also redirects
    r2 = client.get("/", headers={"Host": "127.0.0.1:5008", "X-Forwarded-Host": "ZIZHU.922928.DE"})
    assert r2.status_code == 302
    assert r2.headers.get("Location", "").endswith("/self_service_public")

    # Non-matching Host still goes to /web_login
    r3 = client.get("/", headers={"Host": "tfm.922928.de"})
    assert r3.status_code == 302
    assert r3.headers.get("Location", "").endswith("/web_login")


def test_extension_config_renders_chain_status():
    template = app_mod.app.jinja_env.get_template("extension_config.html")
    # Quick syntax/source check for key markers (full render requires many globals)
    src = (APP_DIR / "templates" / "extension_config.html").read_text(encoding="utf-8")
    assert "selfServiceChainStatus" in src
    assert "不依赖" in src and "bot.token" in src
    assert "self_service_public_hosts" in src
    assert "bool(" not in src.split("selfServiceChainStatus")[0].splitlines()[-8:]
    assert template is not None


def test_self_service_public_fallback_card_rendered():
    with app_mod.app.test_request_context("/self_service_public"):
        template = app_mod.app.jinja_env.get_template("self_service_public.html")
        html = template.render(
            version="0.13.83",
            enabled=True,
            public_enabled=True,
            require_access_key=False,
            access_granted=True,
            emby_login_available=True,
            emby_logged_in=True,
            emby_binding_label="zhoujun",
            has_open_api_key=True,
            storage_label="115",
            request_id="rid123",
            request_result={
                "status": "interactive",
                "message": "已找到 2 条候选资源",
                "resources": [
                    {"title": "沙丘 (2021)", "note": "4K 0积分"},
                    {"title": "沙丘2 (2024)", "note": "4K 杜比"},
                ],
            },
            public_recent_results=[],
        )
        assert "selfServiceFallbackCard" in html
        assert "沙丘 (2021)" in html
        assert "沙丘2 (2024)" in html


def test_resource_is_dolby_scans_remark_and_note_fields():
    assert app_mod._resource_is_dolby({"title": "沙丘 (2021)", "remark": "独家杜比视界P8 4K蓝光原盘REMUX"}) is True
    assert app_mod._resource_is_dolby({"title": "沙丘 (2021)", "note": "保留Dolby Vision 国语双格式"}) is True
    assert app_mod._resource_is_dolby({"title": "沙丘", "summary": "4K · 蓝光原盘 · REMUX · DV&HDR · TrueHD Atmos"}) is True
    assert app_mod._resource_is_dolby({"title": "沙丘 (2021)", "notes": "4K REMUX 24FPS DV HDR10"}) is True
    assert app_mod._resource_is_dolby({"title": "沙丘 (2021)", "remark": "1080P SDR AAC"}) is False


def test_dark_badge_contrast_and_bullet_cleanup():
    pub_css = (APP_DIR / "static" / "pages" / "public_base.css").read_text(encoding="utf-8")
    assert ".card-body span:not(.badge)" in pub_css
    ui_css = (APP_DIR / "static" / "ui-theme.css").read_text(encoding="utf-8")
    assert ".badge.text-bg-dark" in ui_css
    assert "#1e1b2e" in ui_css
    js = (APP_DIR / "static" / "pages" / "self_service.js").read_text(encoding="utf-8")
    assert "·•‧・" in js
