import os

# Keep a single worker so monitor subprocess ownership stays in one process.
bind = os.getenv("GUNICORN_BIND", "0.0.0.0:5001")
workers = 1
worker_class = "gthread"
threads = int(os.getenv("GUNICORN_THREADS", "16"))
timeout = int(os.getenv("GUNICORN_TIMEOUT", "120"))
graceful_timeout = int(os.getenv("GUNICORN_GRACEFUL_TIMEOUT", "30"))
accesslog = "-"
errorlog = "-"
capture_output = True
loglevel = os.getenv("GUNICORN_LOG_LEVEL", "info")
preload_app = False

_QUIET_ACCESS_PATHS = frozenset({
    "/api/avdb/status",
    "/api/emby/gap_fill/status",
    "/api/emby/duplicate_scan/status",
    "/api/emby/role_localization/status",
})


def should_log_access(environ) -> bool:
    path = str((environ or {}).get("PATH_INFO") or "")
    return path not in _QUIET_ACCESS_PATHS


try:
    from gunicorn.glogging import Logger as _GunicornLogger

    class QuietPollingAccessLogger(_GunicornLogger):
        def access(self, resp, req, environ, request_time):
            if not should_log_access(environ):
                return
            super().access(resp, req, environ, request_time)

    logger_class = QuietPollingAccessLogger
except ImportError:
    # Gunicorn is not installed in the lightweight test environment.
    pass


def _is_truthy(value: str) -> bool:
    return str(value).strip().lower() in {"1", "true", "yes", "on"}


def post_worker_init(worker):
    if _is_truthy(os.getenv("TG_DISABLE_MONITORS", "0")):
        worker.log.info("TG_DISABLE_MONITORS enabled; skip monitor startup")
        return

    from app.app import (
        start_monitor_process,
        start_file_monitor_process,
        start_bot_monitor_process,
        start_drama_scheduler,
        start_emby_gap_fill_scheduler,
        start_emby_role_localization_auto_scheduler,
        start_emby_library_notify_scheduler,
        start_avdb_scheduler,
        start_huangguo_short_drama_scheduler,
        start_emby_poster_scheduler,
        start_playback_proxy,
        _release_python_memory,
    )

    start_monitor_process()
    start_file_monitor_process()
    start_bot_monitor_process()
    start_drama_scheduler()
    start_emby_gap_fill_scheduler()
    start_emby_role_localization_auto_scheduler()
    start_emby_library_notify_scheduler()
    start_avdb_scheduler()
    start_huangguo_short_drama_scheduler()
    start_emby_poster_scheduler()
    start_playback_proxy()
    _release_python_memory()
    worker.log.info("Background monitor tasks started in worker pid=%s", worker.pid)


def worker_exit(server, worker):
    try:
        from app.app import (
            tg_monitor_mgr,
            file_monitor_mgr,
            bot_monitor_mgr,
            _DRAMA_SCHEDULER_STOP_EVENT,
            _EMBY_GAP_FILL_SCHEDULER_STOP_EVENT,
            _EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT,
            _EMBY_LIBRARY_NOTIFY_STOP_EVENT,
            _AVDB_SCHEDULER_STOP_EVENT,
            _HUANGGUO_SHORT_DRAMA_SCHEDULER_STOP_EVENT,
            _EMBY_POSTER_SCHEDULER_STOP_EVENT,
        )

        tg_monitor_mgr.stop()
        file_monitor_mgr.stop()
        bot_monitor_mgr.stop()
        _DRAMA_SCHEDULER_STOP_EVENT.set()
        _EMBY_GAP_FILL_SCHEDULER_STOP_EVENT.set()
        _EMBY_ROLE_LOCALIZATION_AUTO_STOP_EVENT.set()
        _EMBY_LIBRARY_NOTIFY_STOP_EVENT.set()
        _AVDB_SCHEDULER_STOP_EVENT.set()
        _HUANGGUO_SHORT_DRAMA_SCHEDULER_STOP_EVENT.set()
        _EMBY_POSTER_SCHEDULER_STOP_EVENT.set()
        from app.app import stop_playback_proxy
        stop_playback_proxy()
    except Exception as exc:
        worker.log.warning("Worker exit cleanup failed: %s", exc)
