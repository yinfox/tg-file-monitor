"""Configuration defaults, legacy migration, and environment-variable overrides."""

from __future__ import annotations

import json
import os
from flask import flash


def _build_default_config(app_mod) -> dict:
    return {
        "telegram": {
            "api_id": None,
            "api_hash": None,
            "session_name": app_mod.TELEGRAM_SESSION_NAME,
        },
        "web_auth": {
            "username": "admin",
            "password_hash": None,
        },
        "wxpusher": app_mod._default_wxpusher_config(),
        "channels_to_forward": [],
        "file_monitoring_tasks": [],
        "file_monitor_scan_interval": 5,
        "file_monitor_dir_state_check_interval": 0,
        "file_monitor_max_workers": 5,
        "file_monitor_local_workers": 2,
        "file_monitor_rar_max_workers": 1,
        "download_concurrency": 2,
        "download_queue_maxsize": 200,
        "startup_tv_whitelist_scan_limit": 20,
        "log_refresh_interval_seconds": app_mod.LOG_REFRESH_INTERVAL_DEFAULT,
        "log_auto_refresh_enabled": False,
        "log_tail_lines": app_mod.LOG_TAIL_LINES,
        "log_tail_max_bytes": app_mod.LOG_TAIL_MAX_BYTES,
        "log_retention_days": app_mod.LOG_RETENTION_DAYS_DEFAULT,
        "log_insights_window_minutes": 5,
        "self_service_enabled": False,
        "self_service_target_user_ids": "",
        "self_service_notify_user_ids": "",
        "self_service_notify_sender": "telegram_monitor",
        "self_service_search_max_results": 5,
        "self_service_use_open_api": False,
        "self_service_resource_provider": "hdhive",
        "self_service_open_api_rate_limit_per_minute": 3,
        "self_service_open_api_no_site_fallback": True,
        "self_service_storage_mode": "any",
        "share_folder_clean": {"enabled": True, "append_year": True},
        "self_service_public_enabled": False,
        "self_service_public_access_key": "",
        "self_service_public_rate_limit": {
            "enabled": True,
            "window_seconds": 300,
            "max_requests": 3,
        },
        "hdhive_base_url": "https://re0.me",
        "hdhive_open_api_key": "",
        "hdhive_open_api_client_id": "",
        "hdhive_open_api_access_token": "",
        "hdhive_open_api_refresh_token": "",
        "hdhive_open_api_direct_unlock": False,
        "hdhive_auto_unlock_max_points": 0,
        "hdhive_open_api_relay_max_score_cap": 0,
        "hdhive_open_api_relay_server_enabled": False,
        "hdhive_open_api_relay_public_base_url": "",
        "hdhive_open_api_relay_invite_key": "",
        "hdhive_open_api_relay_enabled": False,
        "hdhive_open_api_relay_base_url": "",
        "hdhive_open_api_relay_token": "",
        "hdhive_open_api_relay_status_interval_minutes": app_mod.HDHIVE_OPEN_API_RELAY_STATUS_INTERVAL_DEFAULT_MINUTES,
        "hdhive_symedia_bridge_enabled": False,
        "hdhive_symedia_bridge_base_url": "",
        "hdhive_symedia_bridge_username": "",
        "hdhive_symedia_bridge_password": "",
        "hdhive_symedia_bridge_cloud_type": "channel_115",
        "hdhive_symedia_bridge_transfer_mode": "local_115",
        "hdhive_symedia_bridge_share_resolve_path": "",
        "hdhive_symedia_bridge_115_parent_id": "",
        "hdhive_symedia_bridge_115_parent_name": "",
        "hdhive_symedia_bridge_relay_server_enabled": False,
        "hdhive_symedia_bridge_relay_max_score_cap": 0,
        "hdhive_symedia_bridge_relay_public_base_url": "",
        "hdhive_symedia_bridge_relay_enabled": False,
        "hdhive_symedia_bridge_relay_base_url": "",
        "hdhive_symedia_bridge_relay_token": "",
        "allowed_browse_path": os.getcwd(),
        "restricted_channels": [],
        "proxy": {"telegram": {}, "service": {}, "downloader": {}},
        "115_cookie": "",
        "115_secondary_cookie": "",
        "115_secondary_target_cid": "",
        "playback_proxy": app_mod._default_playback_proxy_config(),
        "115_cid_aliases": {},
        "115_target_cid": "",
        "115_auto_cleanup_enabled": False,
        "115_auto_cleanup_cid": "",
        "115_auto_cleanup_interval_minutes": 1440,
        "115_auto_cleanup_include_dirs": False,
        "115_jav_rename_enabled": False,
        "115_jav_rename_cid": "",
        "115_jav_rename_interval_minutes": 5,
        "115_jav_rename_min_age_seconds": 120,
        "guangya_access_token": "",
        "guangya_refresh_token": "",
        "guangya_target_cid": "",
        "guangya_target_path": "",
        "guangya_use_message_title": True,
        "guangya_token_refresh_interval_hours": 1,
        "avdb": app_mod.normalize_avdb_config({}),
        "huangguo_short_drama": app_mod._default_huangguo_short_drama_config(),
        "bot": {"token": "", "secondary_token": ""},
        "debug_mode": False,
        "trace_media_detection": False,
        "download_risk_control": {
            "enabled": True,
            "per_channel_max_downloads_per_minute": 6,
            "duplicate_cooldown_seconds": 300,
            "max_single_file_size_mb": 4096,
            "min_free_space_gb": 5,
            "download_timeout_dynamic_enabled": True,
            "download_timeout_base_seconds": 1800,
            "download_timeout_max_seconds": 10800,
            "download_timeout_buffer_seconds": 300,
            "download_timeout_min_speed_mb_s": 1.0,
        },
        "download_queue_alert": {
            "enabled": False,
            "threshold": 100,
            "cooldown_seconds": 600,
            "notify_user_ids": "",
        },
        "download_queue_throttle": {
            "enabled": True,
            "threshold": 100,
            "recover_threshold": 0,
            "min_concurrency": 1,
        },
        "drama_calendar": {
            "source": "calendar,mp_ranking",
            "mp_ranking_min_year": 0,
            "mp_ranking_categories": "",
            "mp_ranking_regions": "",
            "mp_ranking_air_statuses": "",
            "mp_ranking_ended_grace_days": 14,
            "home_url": "",
            "post_url": "",
            "calendar_categories": "",
            "calendar_regions": "",
            "calendar_air_statuses": "",
            "calendar_whitelist_keywords": "",
            "calendar_blacklist_keywords": "",
            "exclude_short_drama": True,
            "maoyan_url": "https://piaofang.maoyan.com/box-office?ver=normal",
            "maoyan_top_n": 0,
            "maoyan_flaresolverr_url": "",
            "maoyan_dashboard_url": "https://piaofang.maoyan.com/i/dashboard/movie",
            "include_maoyan_web_heat": False,
            "maoyan_web_heat_url": "https://piaofang.maoyan.com/web-heat",
            "maoyan_web_heat_top_n": 0,
            "maoyan_web_movie_url": "https://piaofang.maoyan.com/web-heat#4",
            "maoyan_web_movie_top_n": 0,
            "maoyan_whitelist_keywords": "",
            "maoyan_blacklist_keywords": "",
            "maoyan_web_movie_whitelist_keywords": "",
            "maoyan_web_movie_blacklist_keywords": "",
            "remove_web_movie_after_days": -1,
            "douban_url": "https://m.douban.com/subject_collection/tv_american",
            "douban_top_n": 20,
            "douban_asia_top_n": 20,
            "douban_domestic_top_n": 20,
            "douban_variety_top_n": 20,
            "douban_animation_top_n": 20,
            "douban_whitelist_keywords": "",
            "douban_blacklist_keywords": "",
            "douban_asia_whitelist_keywords": "",
            "douban_asia_blacklist_keywords": "",
            "douban_domestic_whitelist_keywords": "",
            "douban_domestic_blacklist_keywords": "",
            "douban_variety_whitelist_keywords": "",
            "douban_variety_blacklist_keywords": "",
            "douban_animation_whitelist_keywords": "",
            "douban_animation_blacklist_keywords": "",
            "remove_movie_premiere_after_days": 365,
            "movie_finish_after_days": 14,
            "remove_finished_after_days": -1,
            "stale_finished_days": 14,
            "line_keywords": "上线,开播",
            "title_alias_map": "",
            "env_files": "",
            "env_key": "DRAMA_CALENDAR_REGEX",
            "backup_before_write": True,
            "append_to_whitelist": True,
            "managed_scope_source_only": True,
            "auto_sync_enabled": False,
            "auto_sync_interval_minutes": 60,
            "auto_sync_cron_expr": "",
            "finish_detect_mode": "hybrid",
            "tmdb_api_key": "",
            "tmdb_language": "zh-CN",
            "tmdb_region": "CN",
            "tmdb_year_tolerance": 2,
            "tmdb_min_score": 70,
            "moviepilot_sync": app_mod._default_moviepilot_sync_config(),
            "emby_gap_fill": app_mod._default_emby_gap_fill_config(),
            "danmu_auto_download": app_mod._default_danmu_auto_download_config(),
            "emby_role_localization": app_mod._default_emby_role_localization_config(),
            "emby_library_notify": app_mod._default_emby_library_notify_config(),
        },
    }


def _normalize_group_order(config: dict) -> None:
    if "allowed_browse_path" not in config:
        config["allowed_browse_path"] = os.getcwd()
    if "restricted_channels" not in config or not isinstance(config.get("restricted_channels"), list):
        config["restricted_channels"] = []
    if "group_order" not in config or not isinstance(config.get("group_order"), list):
        config["group_order"] = []
    normalized_group_order = []
    seen_group_names = set()
    for raw_group_name in config.get("group_order", []):
        group_name = str(raw_group_name or "").strip()
        if not group_name or group_name in seen_group_names:
            continue
        seen_group_names.add(group_name)
        normalized_group_order.append(group_name)
    for entry in config.get("restricted_channels", []):
        if not isinstance(entry, dict):
            continue
        group_name = str(entry.get("group_name") or "").strip() or "默认分组"
        entry["group_name"] = group_name
        if group_name in seen_group_names:
            continue
        seen_group_names.add(group_name)
        normalized_group_order.append(group_name)
    config["group_order"] = normalized_group_order


def _normalize_scalar_defaults(config: dict, default_config: dict) -> None:
    for key in (
        "file_monitor_scan_interval",
        "file_monitor_dir_state_check_interval",
        "file_monitor_max_workers",
        "file_monitor_local_workers",
        "115_auto_cleanup_enabled",
        "115_auto_cleanup_cid",
        "115_auto_cleanup_interval_minutes",
        "115_auto_cleanup_include_dirs",
        "115_jav_rename_enabled",
        "115_jav_rename_cid",
        "115_jav_rename_interval_minutes",
        "115_jav_rename_min_age_seconds",
        "download_concurrency",
        "startup_tv_whitelist_scan_limit",
        "log_refresh_interval_seconds",
        "log_auto_refresh_enabled",
        "log_tail_lines",
        "log_tail_max_bytes",
        "log_retention_days",
        "log_insights_window_minutes",
    ):
        if key not in config:
            config[key] = default_config[key]


def _normalize_self_service_config(config: dict, default_config: dict, app_mod) -> None:
    for key in (
        "self_service_enabled",
        "self_service_target_user_ids",
        "self_service_notify_user_ids",
        "self_service_notify_sender",
        "self_service_search_max_results",
    ):
        if key not in config:
            config[key] = default_config[key]

    if "self_service_use_open_api" not in config:
        config["self_service_use_open_api"] = default_config["self_service_use_open_api"]
    else:
        config["self_service_use_open_api"] = app_mod._parse_config_bool(
            config.get("self_service_use_open_api"),
            default=default_config["self_service_use_open_api"],
        )

    if "self_service_resource_provider" not in config:
        config["self_service_resource_provider"] = default_config["self_service_resource_provider"]
    else:
        config["self_service_resource_provider"] = app_mod._normalize_self_service_resource_provider(
            config.get("self_service_resource_provider")
        )

    if "self_service_open_api_rate_limit_per_minute" not in config:
        config["self_service_open_api_rate_limit_per_minute"] = default_config[
            "self_service_open_api_rate_limit_per_minute"
        ]
    else:
        config["self_service_open_api_rate_limit_per_minute"] = (
            app_mod._normalize_self_service_open_api_rate_limit_per_minute(
                config.get("self_service_open_api_rate_limit_per_minute"),
                default=default_config["self_service_open_api_rate_limit_per_minute"],
            )
        )
        if str(config.get("self_service_open_api_rate_limit_per_minute") or "").strip() == "2":
            config["self_service_open_api_rate_limit_per_minute"] = default_config[
                "self_service_open_api_rate_limit_per_minute"
            ]

    if "self_service_open_api_no_site_fallback" not in config:
        config["self_service_open_api_no_site_fallback"] = default_config[
            "self_service_open_api_no_site_fallback"
        ]
    else:
        config["self_service_open_api_no_site_fallback"] = app_mod._parse_config_bool(
            config.get("self_service_open_api_no_site_fallback"),
            default=default_config["self_service_open_api_no_site_fallback"],
        )

    if "self_service_storage_mode" not in config:
        legacy_only_115 = bool(config.get("self_service_only_115", False))
        config["self_service_storage_mode"] = (
            "115" if legacy_only_115 else default_config["self_service_storage_mode"]
        )
    else:
        mode = app_mod._normalize_self_service_storage_mode(config.get("self_service_storage_mode"))
        if mode != str(config.get("self_service_storage_mode") or "").strip().lower():
            config["self_service_storage_mode"] = default_config["self_service_storage_mode"]

    if "self_service_public_enabled" not in config:
        config["self_service_public_enabled"] = default_config["self_service_public_enabled"]
    if "self_service_public_access_key" not in config:
        config["self_service_public_access_key"] = default_config["self_service_public_access_key"]
    if "self_service_public_rate_limit" not in config or not isinstance(
        config.get("self_service_public_rate_limit"), dict
    ):
        config["self_service_public_rate_limit"] = default_config["self_service_public_rate_limit"].copy()
    else:
        merged_public_rate = default_config["self_service_public_rate_limit"].copy()
        merged_public_rate.update(config.get("self_service_public_rate_limit") or {})
        config["self_service_public_rate_limit"] = merged_public_rate


def _normalize_hdhive_fields(config: dict, default_config: dict, app_mod) -> None:
    if "hdhive_base_url" not in config:
        config["hdhive_base_url"] = default_config["hdhive_base_url"]
    if "hdhive_open_api_key" not in config:
        config["hdhive_open_api_key"] = default_config["hdhive_open_api_key"]
    if "hdhive_open_api_client_id" not in config:
        config["hdhive_open_api_client_id"] = default_config["hdhive_open_api_client_id"]
    else:
        config["hdhive_open_api_client_id"] = str(config.get("hdhive_open_api_client_id") or "").strip()
    if "hdhive_open_api_access_token" not in config:
        config["hdhive_open_api_access_token"] = default_config["hdhive_open_api_access_token"]
    if "hdhive_open_api_refresh_token" not in config:
        config["hdhive_open_api_refresh_token"] = default_config["hdhive_open_api_refresh_token"]
    if "hdhive_open_api_direct_unlock" not in config:
        config["hdhive_open_api_direct_unlock"] = default_config["hdhive_open_api_direct_unlock"]
    else:
        config["hdhive_open_api_direct_unlock"] = app_mod._parse_config_bool(
            config.get("hdhive_open_api_direct_unlock"),
            default=default_config["hdhive_open_api_direct_unlock"],
        )
    config["hdhive_auto_unlock_max_points"] = app_mod._normalize_hdhive_auto_unlock_max_points(
        config.get("hdhive_auto_unlock_max_points"),
        default=default_config["hdhive_auto_unlock_max_points"],
    )
    config["hdhive_open_api_relay_max_score_cap"] = app_mod._normalize_hdhive_auto_unlock_max_points(
        config.get("hdhive_open_api_relay_max_score_cap"),
        default=default_config["hdhive_open_api_relay_max_score_cap"],
    )
    config["hdhive_symedia_bridge_relay_max_score_cap"] = app_mod._normalize_hdhive_auto_unlock_max_points(
        config.get("hdhive_symedia_bridge_relay_max_score_cap"),
        default=default_config["hdhive_symedia_bridge_relay_max_score_cap"],
    )
    config["hdhive_open_api_relay_status_interval_minutes"] = (
        app_mod._normalize_hdhive_open_api_relay_status_interval_minutes(
            config.get("hdhive_open_api_relay_status_interval_minutes"),
            default=default_config["hdhive_open_api_relay_status_interval_minutes"],
        )
    )
    for key in (
        "hdhive_open_api_relay_public_base_url",
        "hdhive_open_api_relay_invite_key",
        "hdhive_open_api_relay_base_url",
        "hdhive_open_api_relay_token",
        "hdhive_symedia_bridge_base_url",
        "hdhive_symedia_bridge_username",
        "hdhive_symedia_bridge_password",
        "hdhive_symedia_bridge_share_resolve_path",
        "hdhive_symedia_bridge_115_parent_id",
        "hdhive_symedia_bridge_115_parent_name",
        "hdhive_symedia_bridge_relay_public_base_url",
        "hdhive_symedia_bridge_relay_base_url",
        "hdhive_symedia_bridge_relay_token",
    ):
        if key not in config:
            config[key] = default_config[key]
        else:
            config[key] = str(config.get(key) or "").strip()
    if "hdhive_symedia_bridge_cloud_type" not in config:
        config["hdhive_symedia_bridge_cloud_type"] = default_config["hdhive_symedia_bridge_cloud_type"]
    else:
        config["hdhive_symedia_bridge_cloud_type"] = app_mod._normalize_symedia_bridge_cloud_type(
            config.get("hdhive_symedia_bridge_cloud_type")
        )
    if "hdhive_symedia_bridge_transfer_mode" not in config:
        config["hdhive_symedia_bridge_transfer_mode"] = app_mod._normalize_symedia_bridge_transfer_mode(
            "",
            parent_id=config.get("hdhive_symedia_bridge_115_parent_id"),
        )
    else:
        config["hdhive_symedia_bridge_transfer_mode"] = app_mod._normalize_symedia_bridge_transfer_mode(
            config.get("hdhive_symedia_bridge_transfer_mode"),
            parent_id=config.get("hdhive_symedia_bridge_115_parent_id"),
        )
    for key in (
        "hdhive_open_api_relay_server_enabled",
        "hdhive_open_api_relay_enabled",
        "hdhive_symedia_bridge_enabled",
        "hdhive_symedia_bridge_relay_server_enabled",
        "hdhive_symedia_bridge_relay_enabled",
    ):
        if key not in config:
            config[key] = default_config[key]
        else:
            config[key] = app_mod._parse_config_bool(config.get(key), default=default_config[key])
    for legacy_key in app_mod.HDHIVE_LEGACY_CONFIG_KEYS:
        config.pop(legacy_key, None)


def _normalize_proxy_fields(config: dict, default_config: dict) -> None:
    if "proxy" not in config or not isinstance(config.get("proxy"), dict):
        config["proxy"] = json.loads(json.dumps(default_config["proxy"]))
        return
    raw_proxy = config.get("proxy")
    legacy_keys = {"addr", "port", "username", "password"}
    if legacy_keys & set(raw_proxy.keys()):
        legacy_proxy = {
            "addr": str(raw_proxy.get("addr") or "").strip(),
            "port": str(raw_proxy.get("port") or "").strip(),
            "username": str(raw_proxy.get("username") or "").strip(),
            "password": str(raw_proxy.get("password") or "").strip(),
        }
        config["proxy"] = {
            "telegram": dict(legacy_proxy),
            "service": dict(legacy_proxy),
            "downloader": {},
        }
        return
    normalized_proxy = json.loads(json.dumps(default_config["proxy"]))
    for scope in ("telegram", "service", "downloader"):
        scope_cfg = raw_proxy.get(scope)
        if not isinstance(scope_cfg, dict):
            continue
        normalized_proxy[scope] = {
            "addr": str(scope_cfg.get("addr") or "").strip(),
            "port": str(scope_cfg.get("port") or "").strip(),
            "username": str(scope_cfg.get("username") or "").strip(),
            "password": str(scope_cfg.get("password") or "").strip(),
        }
    config["proxy"] = normalized_proxy


def _normalize_huangguo_fields(config: dict, app_mod) -> None:
    config["huangguo_short_drama"] = app_mod._normalize_huangguo_short_drama_config(
        config.get("huangguo_short_drama")
    )
    # Remove retired AI 换脸 / AI 魔改 standalone blocks if present in older configs.
    config.pop("huangguo_ai_huanlian", None)
    config.pop("huangguo_ai_mogai", None)


def _normalize_risk_and_drama_fields(config: dict, default_config: dict, app_mod) -> None:
    if "download_risk_control" not in config or not isinstance(config.get("download_risk_control"), dict):
        config["download_risk_control"] = default_config["download_risk_control"]
    else:
        merged_risk = default_config["download_risk_control"].copy()
        merged_risk.update(config.get("download_risk_control") or {})
        config["download_risk_control"] = merged_risk
    if "download_queue_maxsize" not in config:
        config["download_queue_maxsize"] = default_config["download_queue_maxsize"]
    for q_key in ("download_queue_alert", "download_queue_throttle"):
        if q_key not in config or not isinstance(config.get(q_key), dict):
            config[q_key] = default_config[q_key].copy()
        else:
            merged_q = default_config[q_key].copy()
            merged_q.update(config.get(q_key) or {})
            config[q_key] = merged_q

    if "drama_calendar" not in config or not isinstance(config.get("drama_calendar"), dict):
        config["drama_calendar"] = default_config["drama_calendar"].copy()
        return

    merged_drama = default_config["drama_calendar"].copy()
    raw_drama = config.get("drama_calendar") or {}
    merged_drama.update(raw_drama)

    default_emby_gap_cfg = app_mod._default_emby_gap_fill_config()
    raw_emby_gap_cfg = raw_drama.get("emby_gap_fill")
    if isinstance(raw_emby_gap_cfg, dict):
        merged_emby_gap_cfg = default_emby_gap_cfg.copy()
        merged_emby_gap_cfg.update(raw_emby_gap_cfg)
        if "gap_fill_library_ids" not in raw_emby_gap_cfg:
            merged_emby_gap_cfg["gap_fill_library_ids"] = raw_emby_gap_cfg.get("library_ids") or ""
        merged_drama["emby_gap_fill"] = merged_emby_gap_cfg
    else:
        merged_drama["emby_gap_fill"] = default_emby_gap_cfg

    default_danmu_cfg = app_mod._default_danmu_auto_download_config()
    raw_danmu_cfg = raw_drama.get("danmu_auto_download")
    if isinstance(raw_danmu_cfg, dict):
        merged_danmu_cfg = default_danmu_cfg.copy()
        merged_danmu_cfg.update(raw_danmu_cfg)
    else:
        merged_danmu_cfg = default_danmu_cfg.copy()
        if isinstance(raw_emby_gap_cfg, dict):
            for legacy_key in default_danmu_cfg.keys():
                if legacy_key in raw_emby_gap_cfg:
                    merged_danmu_cfg[legacy_key] = raw_emby_gap_cfg.get(legacy_key)
    merged_drama["danmu_auto_download"] = merged_danmu_cfg

    default_role_localization_cfg = app_mod._default_emby_role_localization_config()
    raw_role_localization_cfg = raw_drama.get("emby_role_localization")
    if isinstance(raw_role_localization_cfg, dict):
        merged_role_localization_cfg = default_role_localization_cfg.copy()
        merged_role_localization_cfg.update(raw_role_localization_cfg)
    else:
        merged_role_localization_cfg = default_role_localization_cfg.copy()
        if isinstance(raw_emby_gap_cfg, dict):
            legacy_map = {
                "role_localization_ai_base_url": "ai_base_url",
                "role_localization_ai_api_key": "ai_api_key",
                "role_localization_ai_model": "ai_model",
                "role_localization_max_items": "max_items",
            }
            for old_key, new_key in legacy_map.items():
                if old_key in raw_emby_gap_cfg:
                    merged_role_localization_cfg[new_key] = raw_emby_gap_cfg.get(old_key)
    merged_drama["emby_role_localization"] = merged_role_localization_cfg

    for sub_key, default_fn in (
        ("emby_library_notify", app_mod._default_emby_library_notify_config),
        ("moviepilot_sync", app_mod._default_moviepilot_sync_config),
    ):
        default_sub_cfg = default_fn()
        raw_sub_cfg = raw_drama.get(sub_key)
        if isinstance(raw_sub_cfg, dict):
            merged_sub_cfg = default_sub_cfg.copy()
            merged_sub_cfg.update(raw_sub_cfg)
            merged_drama[sub_key] = merged_sub_cfg
        else:
            merged_drama[sub_key] = default_sub_cfg

    for key in (
        "douban_asia_top_n",
        "douban_domestic_top_n",
        "douban_variety_top_n",
        "douban_animation_top_n",
    ):
        if key not in raw_drama:
            merged_drama[key] = int(merged_drama.get("douban_top_n", 0) or 0)
    merged_drama["douban_url"] = app_mod._normalize_douban_collection_url(
        str(merged_drama.get("douban_url") or ""),
        fallback_url=default_config["drama_calendar"]["douban_url"],
    )
    app_mod._apply_drama_calendar_default_migration(merged_drama)
    config["drama_calendar"] = merged_drama


def _apply_env_overrides(config: dict, app_mod) -> None:
    if os.environ.get("TELEGRAM_API_ID"):
        try:
            config["telegram"]["api_id"] = int(os.environ.get("TELEGRAM_API_ID"))
        except ValueError:
            pass
    if os.environ.get("TELEGRAM_API_HASH"):
        config["telegram"]["api_hash"] = os.environ.get("TELEGRAM_API_HASH")

    env_bot_token = os.environ.get("TELEGRAM_BOT_TOKEN")
    if env_bot_token:
        config.setdefault("bot", {})
        if not (config.get("bot", {}).get("token") or "").strip():
            config["bot"]["token"] = env_bot_token

    if os.environ.get("COOKIE_115"):
        app_mod._set_115_cookie(config, os.environ.get("COOKIE_115"))
    elif os.environ.get("WEB_115_COOKIE"):
        app_mod._set_115_cookie(config, os.environ.get("WEB_115_COOKIE"))

    for env_key, cfg_key in (
        ("GUANGYA_ACCESS_TOKEN", "guangya_access_token"),
        ("GUANGYA_REFRESH_TOKEN", "guangya_refresh_token"),
        ("GUANGYA_TARGET_CID", "guangya_target_cid"),
    ):
        if os.environ.get(env_key):
            config[cfg_key] = os.environ.get(env_key, "").strip()

    bool_env_map = (
        ("HDHIVE_OPEN_API_RELAY_SERVER_ENABLED", "hdhive_open_api_relay_server_enabled"),
        ("HDHIVE_OPEN_API_RELAY_ENABLED", "hdhive_open_api_relay_enabled"),
        ("HDHIVE_SYMEDIA_BRIDGE_ENABLED", "hdhive_symedia_bridge_enabled"),
        ("HDHIVE_SYMEDIA_BRIDGE_RELAY_SERVER_ENABLED", "hdhive_symedia_bridge_relay_server_enabled"),
        ("HDHIVE_SYMEDIA_BRIDGE_RELAY_ENABLED", "hdhive_symedia_bridge_relay_enabled"),
    )
    for env_key, cfg_key in bool_env_map:
        raw_val = (os.environ.get(env_key) or "").strip().lower()
        if raw_val in ("1", "true", "yes", "on"):
            config[cfg_key] = True
        elif raw_val in ("0", "false", "no", "off"):
            config[cfg_key] = False

    str_env_map = (
        ("HDHIVE_OPEN_API_KEY", "hdhive_open_api_key"),
        ("HDHIVE_OPEN_API_CLIENT_ID", "hdhive_open_api_client_id"),
        ("HDHIVE_OPEN_API_ACCESS_TOKEN", "hdhive_open_api_access_token"),
        ("HDHIVE_OPEN_API_REFRESH_TOKEN", "hdhive_open_api_refresh_token"),
        ("HDHIVE_OPEN_API_RELAY_PUBLIC_BASE_URL", "hdhive_open_api_relay_public_base_url"),
        ("HDHIVE_OPEN_API_RELAY_INVITE_KEY", "hdhive_open_api_relay_invite_key"),
        ("HDHIVE_OPEN_API_RELAY_BASE_URL", "hdhive_open_api_relay_base_url"),
        ("HDHIVE_OPEN_API_RELAY_TOKEN", "hdhive_open_api_relay_token"),
        ("HDHIVE_SYMEDIA_BRIDGE_BASE_URL", "hdhive_symedia_bridge_base_url"),
        ("HDHIVE_SYMEDIA_BRIDGE_USERNAME", "hdhive_symedia_bridge_username"),
        ("HDHIVE_SYMEDIA_BRIDGE_PASSWORD", "hdhive_symedia_bridge_password"),
        ("HDHIVE_SYMEDIA_BRIDGE_SHARE_RESOLVE_PATH", "hdhive_symedia_bridge_share_resolve_path"),
        ("HDHIVE_SYMEDIA_BRIDGE_115_PARENT_ID", "hdhive_symedia_bridge_115_parent_id"),
        ("HDHIVE_SYMEDIA_BRIDGE_115_PARENT_NAME", "hdhive_symedia_bridge_115_parent_name"),
        ("HDHIVE_SYMEDIA_BRIDGE_RELAY_PUBLIC_BASE_URL", "hdhive_symedia_bridge_relay_public_base_url"),
        ("HDHIVE_SYMEDIA_BRIDGE_RELAY_BASE_URL", "hdhive_symedia_bridge_relay_base_url"),
        ("HDHIVE_SYMEDIA_BRIDGE_RELAY_TOKEN", "hdhive_symedia_bridge_relay_token"),
    )
    for env_key, cfg_key in str_env_map:
        val = (os.environ.get(env_key) or "").strip()
        if val:
            config[cfg_key] = val

    env_hdhive_symedia_cloud_type = (os.environ.get("HDHIVE_SYMEDIA_BRIDGE_CLOUD_TYPE") or "").strip()
    if env_hdhive_symedia_cloud_type:
        config["hdhive_symedia_bridge_cloud_type"] = app_mod._normalize_symedia_bridge_cloud_type(
            env_hdhive_symedia_cloud_type
        )
    env_hdhive_symedia_transfer_mode = (os.environ.get("HDHIVE_SYMEDIA_BRIDGE_TRANSFER_MODE") or "").strip()
    if env_hdhive_symedia_transfer_mode:
        config["hdhive_symedia_bridge_transfer_mode"] = app_mod._normalize_symedia_bridge_transfer_mode(
            env_hdhive_symedia_transfer_mode,
            parent_id=config.get("hdhive_symedia_bridge_115_parent_id"),
        )


def load_config_uncached(app_mod) -> dict:
    """Loads configuration from config.json with environment variable overrides."""
    default_config = _build_default_config(app_mod)
    if not os.path.exists(app_mod.CONFIG_FILE):
        config = default_config
    else:
        try:
            with open(app_mod.CONFIG_FILE, "r", encoding="utf-8") as handle:
                config = json.load(handle)
            _normalize_group_order(config)
            _normalize_scalar_defaults(config, default_config)
            _normalize_self_service_config(config, default_config, app_mod)
            if "wxpusher" not in config or not isinstance(config.get("wxpusher"), dict):
                config["wxpusher"] = default_config["wxpusher"].copy()
            else:
                config["wxpusher"] = app_mod._normalize_wxpusher_config(config.get("wxpusher"))
            _normalize_hdhive_fields(config, default_config, app_mod)
            _normalize_proxy_fields(config, default_config)
            if "trace_media_detection" not in config:
                config["trace_media_detection"] = False
            config["avdb"] = app_mod.normalize_avdb_config(config.get("avdb"))
            _normalize_huangguo_fields(config, app_mod)
            _normalize_risk_and_drama_fields(config, default_config, app_mod)
        except json.JSONDecodeError:
            flash(f"错误: 无法解析 {app_mod.CONFIG_FILE}。请检查文件格式。", "error")
            config = default_config

    _apply_env_overrides(config, app_mod)
    return config
