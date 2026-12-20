import os
import asyncio
import logging
import json
import subprocess
import shutil
import threading
import time
import re
import uuid
import html
from urllib.parse import urlparse, urlunparse
import requests
from concurrent.futures import ThreadPoolExecutor

try:
    from .config_utils import (
        is_netscape_cookie_data_line as _shared_is_netscape_cookie_data_line,
        normalize_cookie_domain as _shared_normalize_cookie_domain,
    )
except ImportError:
    from config_utils import (
        is_netscape_cookie_data_line as _shared_is_netscape_cookie_data_line,
        normalize_cookie_domain as _shared_normalize_cookie_domain,
    )

# Global logging configuration setup
def setup_logging():
    debug_mode = load_debug_mode()
    logging.basicConfig(
        level=logging.DEBUG if debug_mode else logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        force=True
    )

logger = logging.getLogger(__name__)

CONFIG_FILE = 'config/config.json'

_DEBUG_MODE_CACHE = None
_DEBUG_MODE_MTIME = None
_DEBUG_MODE_LAST_CHECK = 0.0
_DEBUG_MODE_CHECK_INTERVAL = 2.0

ANSI_ESCAPE_RE = re.compile(r'\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])')
COOKIE_HTTPONLY_PREFIX = "#HttpOnly_"

_WS_RE = re.compile(r'\s+')
_FILENAME_BAD_CHARS_RE = re.compile(r'[\\/:*?"<>|]+')
_CTRL_CHARS_RE = re.compile(r'[\x00-\x1f]+')
_ZERO_WIDTH_RE = re.compile(r'[\u200b-\u200f\ufeff]+')
_BILIBILI_VIDEO_RE = re.compile(
    r'(?:https?://)?(?:(?:www|m)\.)?bilibili\.com/video/((?:[bB][vV][0-9A-Za-z]+)|(?:[aA][vV]\d+))'
)
_BILIBILI_BANGUMI_RE = re.compile(
    r'(?:https?://)?(?:(?:www|m)\.)?bilibili\.com/bangumi/play/((?:ep|ss)\d+)',
    re.IGNORECASE,
)
_THREADS_META_RES = (
    re.compile(r'property=[\'"]og:title[\'"]\s+content=[\'"]([^\'"]+)[\'"]'),
    re.compile(r'property=[\'"]og:description[\'"]\s+content=[\'"]([^\'"]+)[\'"]'),
    re.compile(r'name=[\'"]description[\'"]\s+content=[\'"]([^\'"]+)[\'"]'),
)
_THREADS_MP4_RE = re.compile(r"https?://[^\"'\s]+\.mp4[^\"'\s]*")
_THREADS_ESCAPED_MP4_RE = re.compile(r"https?:\\/\\/[^\"'\s]+\.mp4[^\"'\s]*")


def _env_timeout_seconds(name: str, default: int, minimum: int = 10) -> int:
    raw = os.environ.get(name)
    if raw is None or not str(raw).strip():
        return default
    try:
        return max(minimum, int(float(str(raw).strip())))
    except Exception:
        return default


_FFPROBE_TIMEOUT_SECONDS = _env_timeout_seconds('FFPROBE_TIMEOUT_SECONDS', 60, minimum=10)
_FFMPEG_REMUX_TIMEOUT_SECONDS = _env_timeout_seconds('FFMPEG_REMUX_TIMEOUT_SECONDS', 600, minimum=30)
_FFMPEG_TRANSCODE_TIMEOUT_SECONDS = _env_timeout_seconds('FFMPEG_TRANSCODE_TIMEOUT_SECONDS', 1200, minimum=60)


def _safe_remove_partial_file(path: str) -> None:
    if not path:
        return
    try:
        if os.path.exists(path):
            os.remove(path)
    except Exception:
        pass


def _run_subprocess_with_timeout(cmd, *, timeout: int, check: bool = True, capture_output: bool = True, text: bool = True):
    try:
        return subprocess.run(
            cmd,
            check=check,
            capture_output=capture_output,
            text=text,
            timeout=timeout,
        )
    except TypeError as exc:
        if 'timeout' not in str(exc):
            raise
        return subprocess.run(
            cmd,
            check=check,
            capture_output=capture_output,
            text=text,
        )


def _is_netscape_cookie_data_line(line: str) -> bool:
    return _shared_is_netscape_cookie_data_line(line, httponly_prefix=COOKIE_HTTPONLY_PREFIX)


def _normalize_cookie_domain(domain: str) -> str:
    return _shared_normalize_cookie_domain(domain, httponly_prefix=COOKIE_HTTPONLY_PREFIX)

def load_debug_mode():
    """从配置文件加载 debug_mode 设置"""
    global _DEBUG_MODE_CACHE, _DEBUG_MODE_MTIME, _DEBUG_MODE_LAST_CHECK
    now = time.monotonic()
    if _DEBUG_MODE_CACHE is not None and (now - _DEBUG_MODE_LAST_CHECK) < _DEBUG_MODE_CHECK_INTERVAL:
        return _DEBUG_MODE_CACHE
    _DEBUG_MODE_LAST_CHECK = now
    try:
        mtime = os.path.getmtime(CONFIG_FILE)
    except Exception:
        mtime = None
    if _DEBUG_MODE_CACHE is not None and mtime == _DEBUG_MODE_MTIME:
        return _DEBUG_MODE_CACHE

    debug_mode = False
    try:
        if os.path.exists(CONFIG_FILE):
            with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
                config = json.load(f)
                debug_mode = bool(config.get('debug_mode', False))
    except Exception:
        debug_mode = False

    _DEBUG_MODE_CACHE = debug_mode
    _DEBUG_MODE_MTIME = mtime
    return debug_mode

def _get_yt_dlp():
    mod = globals().get("yt_dlp")
    if mod is None:
        import yt_dlp as _yt_dlp
        globals()["yt_dlp"] = _yt_dlp
        mod = _yt_dlp
    return mod


def __getattr__(name: str):
    if name == "yt_dlp":
        return _get_yt_dlp()
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


class Downloader:
    def __init__(self):
        self.download_logs = []
        self.executor = ThreadPoolExecutor(max_workers=2) # Limit concurrent downloads
        self.last_error_message = ""
        self.js_runtime_missing = False
        self.last_cookies_supplied = False
        self.ffmpeg_path = None
        self.ffprobe_path = None
        self.last_download_metadata = {}
        self.last_download_path = ""
        self.last_source_platform = ""
        self._last_summary_cache = {}
        self._source_platform_override = None
        self._assume_streaming_compatible = False
        self._log_lock = threading.RLock()
        self._log_seq = 0
        self._active_tasks = 0

    def _ensure_ffmpeg_tools(self):
        import shutil

        if self.ffmpeg_path and os.path.exists(self.ffmpeg_path):
            return self.ffmpeg_path, self.ffprobe_path

        ffmpeg_path = shutil.which('ffmpeg')
        ffprobe_path = shutil.which('ffprobe')

        if not ffmpeg_path:
            try:
                import imageio_ffmpeg
                ffmpeg_path = imageio_ffmpeg.get_ffmpeg_exe()
            except Exception:
                ffmpeg_path = None

        if ffmpeg_path and not ffprobe_path:
            try:
                sibling_ffprobe = os.path.join(os.path.dirname(ffmpeg_path), 'ffprobe')
                if os.path.exists(sibling_ffprobe):
                    ffprobe_path = sibling_ffprobe
            except Exception:
                pass

        self.ffmpeg_path = ffmpeg_path
        self.ffprobe_path = ffprobe_path
        return ffmpeg_path, ffprobe_path

    def _log_hook(self, d):
        if d['status'] == 'downloading':
            try:
                p = d.get('_percent_str', 'N/A').replace('%','')
                self.log(f"正在下载: {p}% - 剩余 {d.get('_eta_str', 'N/A')}", "info")
            except Exception:
                pass
        elif d['status'] == 'finished':
            self.log(f"下载完成: {d['filename']}", "success")
        elif d['status'] == 'error':
             self.log(f"错误: {d}", "error")

    def _normalize_threads_url(self, url: str) -> str:
        if not url:
            return url
        try:
            parsed = urlparse(url)
        except Exception:
            return url
        host = (parsed.netloc or '').lower()
        if 'threads.com' not in host and 'threads.net' not in host:
            return url
        # Use threads.net domain and strip tracking query params.
        new_netloc = 'www.threads.net'
        new_path = parsed.path or ''
        return urlunparse((parsed.scheme or 'https', new_netloc, new_path, '', '', ''))

    def _build_threads_url_candidates(self, url: str) -> list:
        normalized = self._normalize_threads_url(url or '')
        candidates = []

        try:
            parsed = urlparse(normalized or url or '')
            parts = [p for p in (parsed.path or '').split('/') if p]
        except Exception:
            parts = []

        shortcode = None
        if parts:
            if parts[0] == 't' and len(parts) > 1:
                shortcode = parts[1]
            elif 'post' in parts:
                idx = parts.index('post')
                if idx + 1 < len(parts):
                    shortcode = parts[idx + 1]

        if shortcode:
            candidates.append(f"https://www.threads.net/t/{shortcode}")
            candidates.append(f"https://www.threads.net/t/{shortcode}/embed")

        if normalized:
            candidates.append(normalized)
        elif url:
            candidates.append(url)

        # de-dup while preserving order
        seen = set()
        result = []
        for c in candidates:
            if not c or c in seen:
                continue
            seen.add(c)
            result.append(c)
        return result

    def _extract_threads_shortcode(self, url: str) -> str:
        try:
            parsed = urlparse(url)
        except Exception:
            return ''
        parts = [p for p in (parsed.path or '').split('/') if p]
        if not parts:
            return ''
        if parts[0] == 't' and len(parts) > 1:
            return parts[1]
        if 'post' in parts:
            idx = parts.index('post')
            if idx + 1 < len(parts):
                return parts[idx + 1]
        return ''

    def _sanitize_filename_component(self, text: str, max_len: int = 80) -> str:
        value = str(text or '').strip()
        if not value:
            return ''
        value = _WS_RE.sub(' ', value)
        value = _FILENAME_BAD_CHARS_RE.sub('_', value)
        value = _CTRL_CHARS_RE.sub('', value)
        value = value.strip(' ._')
        if max_len and len(value) > max_len:
            value = value[:max_len].rstrip(' ._')
        return value

    def _unique_path(self, path: str) -> str:
        base, ext = os.path.splitext(path)
        candidate = path
        counter = 1
        while os.path.exists(candidate):
            candidate = f"{base}_{counter}{ext}"
            counter += 1
        return candidate

    def _download_direct_file(self, url: str, output_dir: str, filename_hint: str = '', proxy: str = None) -> str:
        safe_hint = self._sanitize_filename_component(filename_hint, max_len=80)
        if not safe_hint:
            safe_hint = f"direct_{int(time.time())}"
        base_path = os.path.join(output_dir, f"{safe_hint}.mp4")
        final_path = self._unique_path(base_path)

        tmp_path = final_path + '.tmp'
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
            'Referer': 'https://www.threads.net/',
        }
        req_kwargs = {'headers': headers, 'stream': True, 'timeout': 30}
        if proxy:
            req_kwargs['proxies'] = {'http': proxy, 'https': proxy}
        total = 0
        downloaded = 0
        last_log = time.time()
        last_percent = 0
        try:
            with requests.get(url, **req_kwargs) as r:
                r.raise_for_status()
                total = int(r.headers.get('content-length') or 0)
                with open(tmp_path, 'wb') as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024):
                        if not chunk:
                            continue
                        f.write(chunk)
                        downloaded += len(chunk)
                        now = time.time()
                        if total > 0:
                            percent = int(downloaded * 100 / total)
                        else:
                            percent = 0
                        if percent - last_percent >= 5 or (now - last_log) >= 1:
                            last_percent = percent
                            last_log = now
                            if total > 0:
                                self.log(f"直接下载进度: {percent}% ({downloaded}/{total})", "info")
            if os.path.exists(tmp_path):
                os.replace(tmp_path, final_path)
            self.last_download_path = final_path
            return final_path
        except Exception as e:
            try:
                if os.path.exists(tmp_path):
                    os.remove(tmp_path)
            except Exception:
                pass
            self.log(f"直链下载失败: {type(e).__name__}: {e}", "error")
            return ""

    def _build_cookie_header_for_domains(self, cookies_file, domains: list) -> str:
        if not cookies_file or not os.path.exists(cookies_file):
            return ''
        cookie_header = []
        temp_path = None
        try:
            prepared = self._prepare_cookies(cookies_file)
            temp_path = prepared if prepared != cookies_file else None
            with open(prepared, 'r', encoding='utf-8') as f:
                for line in f:
                    line = line.strip()
                    if not _is_netscape_cookie_data_line(line):
                        continue
                    parts = line.split('\t')
                    if len(parts) < 7:
                        continue
                    domain = _normalize_cookie_domain(parts[0]).lstrip('.')
                    name = parts[5].strip()
                    value = parts[6].strip()
                    if not name:
                        continue
                    if any(domain.endswith(d) for d in domains):
                        cookie_header.append(f"{name}={value}")
        except Exception as e:
            self.log(f"读取 Cookies 失败: {e}", "warning")
        finally:
            if temp_path and os.path.exists(temp_path):
                try:
                    os.remove(temp_path)
                except Exception:
                    pass
        return '; '.join(cookie_header)

    def _extract_threads_title_from_html(self, text: str) -> str:
        if not text:
            return ''
        for pat in _THREADS_META_RES:
            match = pat.search(text)
            if match:
                return html.unescape(match.group(1)).strip()
        return ''

    def _extract_threads_mp4_url(self, url: str, cookie_header: str = '', proxy: str = None) -> tuple[str, str]:
        candidates = self._build_threads_url_candidates(url)
        for cand in candidates:
            if '/embed' not in cand:
                if cand.endswith('/'):
                    embed_url = cand + 'embed'
                else:
                    embed_url = cand + '/embed'
            else:
                embed_url = cand
            headers = {
                'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
                'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                'Accept-Language': 'en-US,en;q=0.9',
                'Referer': 'https://www.threads.net/',
            }
            if cookie_header:
                headers['Cookie'] = cookie_header
            req_kwargs = {'headers': headers, 'timeout': 20}
            if proxy:
                req_kwargs['proxies'] = {'http': proxy, 'https': proxy}
            try:
                resp = requests.get(embed_url, **req_kwargs)
            except Exception as e:
                self.log(f"Threads embed 请求失败: {type(e).__name__}: {e}", "warning")
                continue
            if resp.status_code != 200 or not resp.text:
                continue
            text = resp.text
            title = self._extract_threads_title_from_html(text)
            matches = _THREADS_MP4_RE.findall(text)
            if not matches:
                matches = _THREADS_ESCAPED_MP4_RE.findall(text)
            if matches:
                raw = matches[0]
                cleaned = raw.replace('\\/', '/').replace('\\u0026', '&')
                return html.unescape(cleaned), title
            self.last_error_message = "Threads 该帖子未检测到视频（可能为图文/无视频或需登录）"
            self.log("Threads embed 未找到视频直链", "warning")
        return "", ""

    def log(self, message, level="info"):
        """Adds a log message to the buffer."""
        # 如果是 debug 级别的日志，检查 debug_mode 是否开启
        if level == "debug" and not load_debug_mode():
            return  # debug_mode 关闭时不记录 debug 日志
        
        # Clean color codes if any (yt-dlp might output them)
        clean_message = ANSI_ESCAPE_RE.sub('', message)
        
        import sys
        
        entry = f"[{level.upper()}] {clean_message}"
        if 'no supported javascript runtime could be found' in clean_message.lower():
            self.js_runtime_missing = True
        # Use logger.info/error based on level or just print to stderr
        if level == "error":
            logger.error(clean_message)
        elif level == "warning":
            logger.warning(clean_message)
        elif level == "debug":
            logger.debug(clean_message)
        else:
            logger.info(clean_message)

        if level == "error":
            self.last_error_message = clean_message

        # Force flush stdout/stderr just in case
        sys.stderr.flush()

        with self._log_lock:
            self.download_logs.append(entry)
            if len(self.download_logs) > 200:
                self.download_logs.pop(0)
            self._log_seq += 1

    def get_logs_snapshot(self) -> list:
        with self._log_lock:
            return list(self.download_logs)

    def get_status_snapshot(self) -> dict:
        with self._log_lock:
            active = max(0, int(self._active_tasks or 0))
            seq = int(self._log_seq or 0)
            last_error = str(self.last_error_message or "")
        return {
            "active_tasks": active,
            "running": active > 0,
            "log_seq": seq,
            "last_error": last_error,
        }

    def clear_logs(self):
        """Clears the log buffer."""
        with self._log_lock:
            self.download_logs = []
            self._log_seq += 1
        self.js_runtime_missing = False
        self.last_cookies_supplied = False
        self.last_download_metadata = {}
        self.last_download_path = ""
        self.last_source_platform = ""
        self._last_summary_cache = {}

    def get_last_download_metadata(self):
        return dict(self.last_download_metadata or {})

    def get_last_download_summary(self):
        summary = dict(self.last_download_metadata or {})
        path = self.last_download_path or ""
        if path:
            summary['file_path'] = path
            summary['file_name'] = os.path.basename(path)
            if not summary.get('title'):
                base_title = os.path.splitext(summary['file_name'])[0].strip()
                if base_title:
                    summary['title'] = base_title

        if path and not summary.get('resolution'):
            cache = self._last_summary_cache or {}
            if cache.get('file_path') == path and cache.get('resolution'):
                summary['resolution'] = cache.get('resolution')
            else:
                probe = None
                try:
                    probe = self._probe_media_streams(path)
                except Exception:
                    probe = None
                if probe and probe.get('video_stream'):
                    try:
                        probe_w = int(probe.get('width') or 0)
                        probe_h = int(probe.get('height') or 0)
                        probe_rot = int(probe.get('rotation') or 0) % 360
                        if probe_rot in (90, 270):
                            probe_w, probe_h = probe_h, probe_w
                        if probe_w > 0 and probe_h > 0:
                            summary['resolution'] = f"{probe_w}x{probe_h}"
                    except Exception:
                        pass

        self._last_summary_cache = {
            'file_path': path,
            'resolution': summary.get('resolution'),
            'title': summary.get('title'),
            'file_name': summary.get('file_name'),
            'source_url': summary.get('source_url'),
        }
        return summary

    def get_last_error(self):
        return self.last_error_message

    def get_last_source_platform(self):
        return self._source_platform_override or self.last_source_platform or "generic"

    @staticmethod
    def source_platform_label(platform: str) -> str:
        return {
            "youtube": "YouTube",
            "instagram": "Instagram",
            "threads": "Threads",
            "tiktok": "TikTok",
            "douyin": "抖音",
            "twitter": "X/Twitter",
            "facebook": "Facebook",
            "bilibili": "Bilibili",
        }.get(str(platform or "").strip().lower(), "该平台")

    def get_last_source_platform_label(self):
        return self.source_platform_label(self.get_last_source_platform())

    def _detect_source_platform(self, url: str) -> str:
        try:
            parsed = urlparse(str(url or "").strip())
        except Exception:
            return "generic"
        host = (parsed.netloc or "").lower()
        if "youtube.com" in host or "youtu.be" in host:
            return "youtube"
        if "instagram.com" in host or "cdninstagram.com" in host:
            return "instagram"
        if "threads.net" in host or "threads.com" in host:
            return "threads"
        if "tiktok.com" in host:
            return "tiktok"
        if "douyin.com" in host:
            return "douyin"
        if host in {"x.com", "twitter.com", "t.co"} or host.endswith(".twitter.com"):
            return "twitter"
        if "facebook.com" in host or "fb.watch" in host or host == "fb.com" or host.endswith(".fb.com"):
            return "facebook"
        if "bilibili.com" in host or host == "b23.tv":
            return "bilibili"
        return "generic"

    def is_cookies_required_error(self):
        msg = (self.last_error_message or "").lower()
        return (
            'sign in to confirm you\'re not a bot' in msg
            or 'use --cookies-from-browser or --cookies' in msg
            or 'cookies for the authentication' in msg
            or 'cookies 可能已失效' in msg
            or 'cookies may be expired' in msg
            or '需要登录态 cookies' in msg
            or 'still requires login' in msg
            or 'login required' in msg
            or 'requires authentication' in msg
            or 'not logged in' in msg
            or 'please login' in msg
            or 'please log in' in msg
        )

    def is_youtube_cookies_required_error(self):
        return self.is_cookies_required_error()

    def is_platform_content_restricted_error(self):
        msg = (self.last_error_message or "").lower()
        return (
            "此内容可能为不当内容" in msg
            or "不适用于部分受众" in msg
            or "content may be inappropriate" in msg
            or "not suitable for some audiences" in msg
            or "sensitive content" in msg
            or "age-restricted" in msg
            or "age restricted" in msg
        )

    def is_youtube_client_or_ip_limited_error(self):
        msg = (self.last_error_message or '').lower()
        return (
            'requested format is not available' in msg
            or 'only images are available for download' in msg
            or 'http error 403' in msg
            or 'error code: 152' in msg
            or 'po token' in msg
        )

    def is_js_runtime_missing(self):
        return bool(self.js_runtime_missing)

    def _prepare_cookies(self, cookies_file):
        """
        Check if cookies file is JSON or Raw Header string and convert to Netscape if needed.
        Returns path to a usable cookie file (original or temporary).
        """
        import json
        import time
        
        try:
            with open(cookies_file, 'r', encoding='utf-8') as f:
                content = f.read().strip()
                
            # Case 1: JSON Format
            if content.startswith('[') or content.startswith('{'):
                try:
                    cookies_data = json.loads(content)
                except json.JSONDecodeError:
                    pass # Not valid JSON, fall through
                else:
                    # If it's a dict (Selenium/EditThisCookie format sometimes), wrap in list if needed or extract
                    if isinstance(cookies_data, dict):
                        if 'cookies' in cookies_data:
                            cookies_data = cookies_data['cookies']
                        else:
                            cookies_data = [cookies_data] 

                    if isinstance(cookies_data, list):
                        # Convert to Netscape format
                        netscape_lines = ["# Netscape HTTP Cookie File"]
                        for cookie in cookies_data:
                            domain = cookie.get('domain', '')
                            flag = 'TRUE' if domain.startswith('.') else 'FALSE'
                            path = cookie.get('path', '/')
                            secure = 'TRUE' if cookie.get('secure', False) else 'FALSE'
                            expires = cookie.get('expiry', cookie.get('expirationDate', 0))
                            expires = int(expires) if expires else 0
                            name = cookie.get('name', '')
                            value = cookie.get('value', '')
                            netscape_lines.append(f"{domain}\t{flag}\t{path}\t{secure}\t{expires}\t{name}\t{value}")
                        
                        return self._write_temp_cookies(cookies_file, netscape_lines)

            # Case 2: Raw Cookie Header String (e.g. "key=value; key2=value2")
            # Heuristic: Check for semicolons and equals, but no tabs (which Netscape has)
            if ';' in content and '=' in content and '\t' not in content:
                # Naive parsing of "Cookie: name=value; name2=value2"
                # We need a domain to create a Netscape file. We'll use a catch-all or specific ones if known.
                # Since we don't know the exact domain, we can try adding for common social media domains.
                # Check keywords or assume general compatibility
                target_domains = [
                    '.instagram.com',
                    '.threads.net',
                    '.threads.com',
                    '.facebook.com',
                    '.youtube.com',
                    '.google.com',
                ]
                netscape_lines = ["# Netscape HTTP Cookie File"]
                
                # Remove "Cookie: " prefix if present
                if content.lower().startswith("cookie:"):
                    content = content[7:].strip()
                
                # Split by semicolon
                pairs = [p.strip() for p in content.split(';') if p.strip()]
                
                timestamp = int(time.time()) + 31536000 # Valid for 1 year
                
                for pair in pairs:
                    if '=' not in pair: continue
                    name, value = pair.split('=', 1)
                    name = name.strip()
                    value = value.strip()
                    
                    # We add entries for all likely domains to ensure coverage
                    for domain in target_domains:
                        # domain flag path secure expiration name value
                        netscape_lines.append(f"{domain}\tTRUE\t/\tTRUE\t{timestamp}\t{name}\t{value}")
                
                self.log("Detected raw Cookie header string. Converted to Netscape format.", "info")
                return self._write_temp_cookies(cookies_file, netscape_lines)

            return cookies_file # Looks like Netscape (tabs present) or unknown
        except Exception as e:
            self.log(f"检查 Cookies 格式时出错: {e}", "warning")
            return cookies_file

    def _write_temp_cookies(self, original_file, lines):
        import time
        temp_dir = os.path.dirname(original_file)
        temp_name = f"cookies_netscape_{int(time.time())}_{uuid.uuid4().hex[:8]}.txt"
        temp_path = os.path.join(temp_dir, temp_name)
        with open(temp_path, 'w', encoding='utf-8') as f:
            f.write('\n'.join(lines))
        self.log(f"已生成临时 Cookies 文件: {temp_path}", "info")
        return temp_path

    def _normalize_quality_mode(self, mode):
        normalized = (mode or '').strip()
        if normalized in {'super_fast_720p', 'fast_compatible', 'balanced_hd', 'ultra_quality'}:
            return normalized
        return ''

    def _is_bilibili_url(self, url: str) -> bool:
        try:
            parsed = urlparse(url or '')
        except Exception:
            return False
        host = (parsed.netloc or '').lower()
        if host.startswith('www.'):
            host = host[4:]
        return (
            host == 'bilibili.com'
            or host.endswith('.bilibili.com')
            or host in {'b23.tv', 'bili2233.cn', 'bilibili.tv', 'biliintl.com'}
            or host.endswith('.bilibili.tv')
            or host.endswith('.biliintl.com')
        )

    def _build_bilibili_format_spec(self, quality_mode):
        if quality_mode == 'super_fast_720p':
            return 'bestvideo[height<=720]+bestaudio/best[height<=720]/best'
        if quality_mode == 'fast_compatible':
            return 'bestvideo[height<=1080]+bestaudio/best[height<=1080]/best'
        if quality_mode == 'ultra_quality':
            return 'bestvideo+bestaudio/best'
        return 'bestvideo[height<=2160]+bestaudio/best[height<=2160]/best'

    def _normalize_bilibili_url(self, url: str) -> str:
        raw = html.unescape(str(url or '').strip())
        if not raw:
            return ''
        raw = _ZERO_WIDTH_RE.sub('', raw)
        raw = _WS_RE.sub('', raw)

        video_match = _BILIBILI_VIDEO_RE.search(raw)
        if video_match:
            return f"https://www.bilibili.com/video/{video_match.group(1)}"

        bangumi_match = _BILIBILI_BANGUMI_RE.search(raw)
        if bangumi_match:
            return f"https://www.bilibili.com/bangumi/play/{bangumi_match.group(1)}"

        return raw

    def _build_bilibili_url_candidates(self, url: str) -> list:
        candidates = []
        raw = str(url or '').strip()
        normalized = self._normalize_bilibili_url(raw)
        if normalized:
            candidates.append(normalized)
        try:
            parsed = urlparse(normalized or raw)
        except Exception:
            parsed = None
        if parsed:
            host = (parsed.netloc or '').lower()
            path = parsed.path or ''
            if host in {'www.bilibili.com', 'bilibili.com'} and path.startswith('/video/'):
                mobile_url = urlunparse((
                    parsed.scheme or 'https',
                    'm.bilibili.com',
                    path,
                    '',
                    parsed.query or '',
                    parsed.fragment or '',
                ))
                candidates.append(mobile_url)
        if raw and raw != normalized:
            candidates.append(raw)
        seen = set()
        result = []
        for candidate in candidates:
            if not candidate or candidate in seen:
                continue
            seen.add(candidate)
            result.append(candidate)
        return result

    def _bilibili_ie_key_for_url(self, url: str) -> str:
        try:
            parsed = urlparse(str(url or '').strip())
        except Exception:
            return ''
        host = (parsed.netloc or '').lower()
        path = parsed.path or ''
        if host in {'www.bilibili.com', 'bilibili.com'}:
            if path.startswith('/video/'):
                return 'BiliBili'
            if path.startswith('/bangumi/play/ep'):
                return 'BiliBiliBangumi'
        return ''

    def download_video(self, url, output_dir, cookies_file=None, cookies_from_browser=None, proxy=None, quality_mode_override=None, http_headers=None, outtmpl_override=None, progress_callback=None, force_overwrite=False, concurrent_fragments_override=None):
        """
        Downloads a video using yt-dlp synchronously.
        Should be run in a separate thread/executor.
        Returns the path of the downloaded file (or one of them).
        """
        with self._log_lock:
            self._active_tasks += 1
        try:
            return self._download_video_impl(
                url,
                output_dir,
                cookies_file=cookies_file,
                cookies_from_browser=cookies_from_browser,
                proxy=proxy,
                quality_mode_override=quality_mode_override,
                http_headers=http_headers,
                outtmpl_override=outtmpl_override,
                progress_callback=progress_callback,
                force_overwrite=force_overwrite,
                concurrent_fragments_override=concurrent_fragments_override,
            )
        finally:
            with self._log_lock:
                self._active_tasks = max(0, self._active_tasks - 1)

    def _download_video_impl(self, url, output_dir, cookies_file=None, cookies_from_browser=None, proxy=None, quality_mode_override=None, http_headers=None, outtmpl_override=None, progress_callback=None, force_overwrite=False, concurrent_fragments_override=None):
        if not os.path.exists(output_dir):
            try:
                os.makedirs(output_dir)
            except Exception as e:
                self.log(f"无法创建目录 {output_dir}: {e}", "error")
                return None

        yt_dlp = _get_yt_dlp()

        normalized_url = self._normalize_threads_url(url or '')
        if normalized_url and normalized_url != url:
            self.log(f"Threads 链接已规范化: {url} -> {normalized_url}", "info")
            url = normalized_url
        bilibili_normalized_url = self._normalize_bilibili_url(url or '')
        if bilibili_normalized_url and bilibili_normalized_url != url and self._is_bilibili_url(url):
            self.log(f"Bilibili 链接已规范化: {url} -> {bilibili_normalized_url}", "info")
            url = bilibili_normalized_url

        # Reset per-run state regardless of output_dir existence.
        self.last_error_message = ""
        self.js_runtime_missing = False
        self.last_cookies_supplied = False
        self.last_source_platform = self._detect_source_platform(url)
        self._source_platform_override = None
        self._assume_streaming_compatible = False
        
        ffmpeg_path, ffprobe_path = self._ensure_ffmpeg_tools()
        if ffmpeg_path:
            self.log(f"使用 FFmpeg: {ffmpeg_path}", "info")
        if ffprobe_path:
            self.log(f"使用 FFprobe: {ffprobe_path}", "debug")

        has_ffmpeg = bool(ffmpeg_path)

        # Configure JS runtimes explicitly for yt-dlp EJS path (deno preferred, node fallback).
        js_runtimes_config = {}
        deno_path = shutil.which('deno') or os.path.expanduser('~/.deno/bin/deno')
        if deno_path and os.path.exists(deno_path):
            js_runtimes_config['deno'] = {'path': deno_path}
        node_path = shutil.which('node')
        if node_path:
            js_runtimes_config['node'] = {'path': node_path}

        # Quality profiles:
        # - super_fast_720p: smallest practical output for fastest Telegram upload.
        # - fast_compatible: prioritize Telegram compatibility and upload speed.
        # - balanced_hd: quality-first up to 2K with compatibility fallback.
        # - ultra_quality: quality-first up to 4K with compatibility fallback.
        quality_mode = self._normalize_quality_mode(quality_mode_override) or self._get_quality_mode_from_config()
        format_spec = self._build_format_spec(quality_mode)
        self.log(f"下载画质模式: {quality_mode}", "info")
        merge_format = 'mp4'

        if not has_ffmpeg:
            self.log(
                "未检测到 FFmpeg，无法保证最高画质。请先安装 FFmpeg 后再下载。",
                "error",
            )
            return None

        # Base options
        progress_hooks = [self._log_hook]
        if callable(progress_callback):
            # Keep the callback scoped to this invocation.  Huangguo uses it
            # to publish live task progress without changing the downloader's
            # shared last-error/last-path interface.
            progress_hooks.append(progress_callback)
        base_ydl_opts = {
            'outtmpl': os.path.join(output_dir, '%(title)s [%(id)s].%(ext)s'),
            'progress_hooks': progress_hooks,
            'logger': self, 
            'restrictfilenames': True, 
            'nocheckcertificate': True, 
            'ignoreerrors': False,
            'overwrites': bool(force_overwrite),
            'format': format_spec,
            'http_headers': {
                'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
            },
            'noplaylist': True,
            'remote_components': {'ejs:github', 'ejs:npm'},
            'concurrent_fragments': self._resolve_concurrent_fragments(concurrent_fragments_override),
        }
        if outtmpl_override:
            base_ydl_opts['outtmpl'] = str(outtmpl_override)
        self.log(f"HLS/DASH 分片并发数: {base_ydl_opts.get('concurrent_fragments')}", "info")
        if isinstance(http_headers, dict):
            base_ydl_opts['http_headers'].update({
                str(key): str(value)
                for key, value in http_headers.items()
                if str(key or '').strip() and value is not None
            })

        # Pin ffmpeg location (system or bundled) to guarantee merge capability.
        base_ydl_opts['ffmpeg_location'] = ffmpeg_path
        if js_runtimes_config:
            base_ydl_opts['js_runtimes'] = js_runtimes_config
            runtime_desc = ', '.join(
                f"{name}:{cfg.get('path')}" for name, cfg in js_runtimes_config.items()
            )
            self.log(f"启用 JS runtime: {runtime_desc}", "info")

        # Only enable ffmpeg-dependent output merge/conversion when ffmpeg exists.
        if merge_format:
            base_ydl_opts['merge_output_format'] = merge_format
            # Keep highest quality by merging/remuxing only; avoid extra re-encode convertor.

        if proxy:
            base_ydl_opts['proxy'] = proxy
            self.log(f"正在配置代理: {proxy}", "info")
        else:
            self.log("未配置代理，尝试直连。", "warning")

        # Handle Cookies
        final_cookies_path = None
        if cookies_file and os.path.exists(cookies_file):
            final_cookies_path = self._prepare_cookies(cookies_file)
            base_ydl_opts['cookiefile'] = final_cookies_path
            self.log(f"使用 Cookies: {os.path.basename(cookies_file)}", "info")
            self.last_cookies_supplied = True

        if cookies_from_browser:
            base_ydl_opts['cookiesfrombrowser'] = (cookies_from_browser,)
            self.last_cookies_supplied = True

        # Define client combinations to try for YouTube
        youtube_client_combos = [
            None,
            ['ios'],
            ['web_embedded', 'ios'],
            ['android'],
            ['mweb', 'ios'],
            ['tv', 'web_creator']
        ]

        try:
            self.log(f"开始分析链接 {url}...", "info")
            lower_url = (url or '').lower()
            
            # Non-YouTube
            if "youtube.com" not in lower_url and "youtu.be" not in lower_url:
                is_instagram = "instagram.com" in lower_url
                is_threads = ("threads.com" in lower_url or "threads.net" in lower_url)
                is_tiktok = "tiktok.com" in lower_url or "douyin.com" in lower_url
                is_bilibili = self._is_bilibili_url(url)
                is_twitter = (
                    "x.com" in lower_url
                    or "twitter.com" in lower_url
                    or "t.co/" in lower_url
                )
                is_facebook = (
                    "facebook.com" in lower_url
                    or "fb.watch" in lower_url
                    or "fb.com" in lower_url
                )

                def _run_non_youtube_retry(
                    attempt_headers,
                    source_name,
                    target_url=None,
                    outtmpl_override=None,
                    postprocess=None,
                    ie_key=None,
                ):
                    last_error = None
                    effective_url = target_url or url
                    for idx, headers in enumerate(attempt_headers, start=1):
                        current_opts = base_ydl_opts.copy()
                        if outtmpl_override:
                            current_opts['outtmpl'] = outtmpl_override
                        current_headers = dict(base_ydl_opts.get('http_headers') or {})
                        current_headers.update(headers)
                        current_opts['http_headers'] = current_headers

                        self.log(f"{source_name} 下载尝试 {idx}/{len(attempt_headers)}", "info")
                        try:
                            with yt_dlp.YoutubeDL(current_opts) as ydl:
                                info = ydl.extract_info(effective_url, download=True, ie_key=ie_key)
                                if info:
                                    if postprocess:
                                        result = postprocess(ydl, info)
                                        if result:
                                            return result
                                    return self._process_info(ydl, info)
                        except Exception as e:
                            last_error = e
                            self.log(f"{source_name} 尝试 {idx} 失败: {type(e).__name__}: {e!r}", "warning")

                    if last_error:
                        raise last_error
                    return None

                if is_tiktok:
                    tiktok_attempt_headers = [
                        {
                            'Referer': 'https://www.tiktok.com/',
                            'User-Agent': 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_3 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.3 Mobile/15E148 Safari/604.1',
                        },
                        {
                            'Referer': 'https://www.tiktok.com/',
                            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
                        },
                        {
                            'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
                        },
                    ]

                    return _run_non_youtube_retry(tiktok_attempt_headers, 'TikTok')

                if is_twitter:
                    twitter_attempt_headers = [
                        {
                            'Referer': 'https://x.com/',
                            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
                        },
                        {
                            'Referer': 'https://twitter.com/',
                            'User-Agent': 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_3 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.3 Mobile/15E148 Safari/604.1',
                        },
                        {
                            'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
                        },
                    ]
                    return _run_non_youtube_retry(twitter_attempt_headers, 'X/Twitter')

                if is_facebook:
                    facebook_attempt_headers = [
                        {
                            'Referer': 'https://www.facebook.com/',
                            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
                        },
                        {
                            'Referer': 'https://m.facebook.com/',
                            'User-Agent': 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_3 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.3 Mobile/15E148 Safari/604.1',
                        },
                        {
                            'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
                        },
                    ]
                    return _run_non_youtube_retry(facebook_attempt_headers, 'Facebook')

                if is_threads:
                    threads_attempt_headers = [
                        {
                            'Referer': 'https://www.threads.net/',
                            'User-Agent': 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_3 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.3 Mobile/15E148 Safari/604.1',
                        },
                        {
                            'Referer': 'https://www.threads.net/',
                            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
                        },
                        {
                            'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
                        },
                    ]

                    cookie_header = ''
                    try:
                        cookie_header = self._build_cookie_header_for_domains(
                            cookies_file,
                            ['threads.net', 'threads.com', 'instagram.com', 'cdninstagram.com'],
                        )
                    except Exception:
                        cookie_header = ''
                    threads_shortcode = self._extract_threads_shortcode(url) or uuid.uuid4().hex[:8]
                    mp4_url, threads_title = self._extract_threads_mp4_url(url, cookie_header=cookie_header, proxy=proxy)
                    if mp4_url:
                        self.log("Threads 解析到直链，准备下载", "info")
                        title_hint = self._sanitize_filename_component(threads_title, max_len=80)
                        if title_hint:
                            filename_hint = f"Threads_{title_hint}_{threads_shortcode}"
                        else:
                            filename_hint = f"Threads_{threads_shortcode}"
                        out = self._download_direct_file(mp4_url, output_dir, filename_hint, proxy=proxy)
                        if out:
                            title_for_meta = threads_title.strip() if isinstance(threads_title, str) else ''
                            if not title_for_meta:
                                title_for_meta = f"Threads_{threads_shortcode}"
                            self.last_download_metadata = {
                                'title': title_for_meta,
                                'source_url': url,
                                'resolution': '',
                                'source_platform': 'threads',
                                'assume_streaming_compatible': True,
                            }
                            return out
                    self.log("Threads 未拿到 mp4 直链，回退 yt-dlp 流程", "warning")
                    self._source_platform_override = 'threads'

                    threads_outtmpl = os.path.join(output_dir, f"Threads_{threads_shortcode}.%(ext)s")
                    threads_candidates = self._build_threads_url_candidates(url)
                    expanded_candidates = []
                    for cand in threads_candidates:
                        expanded_candidates.append(cand)
                        if '/embed' not in cand:
                            if cand.endswith('/'):
                                expanded_candidates.append(cand + 'embed')
                            else:
                                expanded_candidates.append(cand + '/embed')
                    # De-dup while preserving order
                    seen = set()
                    fallback_urls = []
                    for cand in expanded_candidates:
                        if not cand or cand in seen:
                            continue
                        seen.add(cand)
                        fallback_urls.append(cand)

                    last_error = None

                    def _threads_postprocess(ydl, info):
                        downloaded_path = self._process_info(ydl, info)
                        if not downloaded_path or not os.path.exists(downloaded_path):
                            return downloaded_path
                        title = self._sanitize_filename_component(info.get('title') if isinstance(info, dict) else '', max_len=80)
                        if title:
                            base_name = f"Threads_{title}_{threads_shortcode}"
                        else:
                            base_name = f"Threads_{threads_shortcode}"
                        ext = os.path.splitext(downloaded_path)[1] or '.mp4'
                        target_path = os.path.join(output_dir, f"{base_name}{ext}")
                        if os.path.abspath(downloaded_path) == os.path.abspath(target_path):
                            self.last_download_path = downloaded_path
                            return downloaded_path
                        target_path = self._unique_path(target_path)
                        try:
                            os.replace(downloaded_path, target_path)
                            self.last_download_path = target_path
                            return target_path
                        except Exception as rename_err:
                            self.log(f"Threads 重命名失败，保留原文件名: {rename_err}", "warning")
                            self.last_download_path = downloaded_path
                            return downloaded_path

                    for idx, target_url in enumerate(fallback_urls, start=1):
                        try:
                            self.log(f"Threads 回退 URL {idx}/{len(fallback_urls)}: {target_url}", "info")
                            result = _run_non_youtube_retry(
                                threads_attempt_headers,
                                'Threads',
                                target_url=target_url,
                                outtmpl_override=threads_outtmpl,
                                postprocess=_threads_postprocess,
                            )
                            if result:
                                return result
                        except Exception as e:
                            last_error = e
                            self.log(f"Threads 回退 URL {idx} 失败: {type(e).__name__}: {e!r}", "warning")

                    if last_error:
                        raise last_error
                    return None

                if is_bilibili:
                    self._source_platform_override = 'bilibili'
                    base_ydl_opts['format'] = self._build_bilibili_format_spec(quality_mode)
                    bilibili_attempt_headers = [
                        {
                            'Referer': 'https://www.bilibili.com/',
                            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8',
                            'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
                            'Cache-Control': 'no-cache',
                            'Pragma': 'no-cache',
                            'Sec-Fetch-Dest': 'document',
                            'Sec-Fetch-Mode': 'navigate',
                            'Sec-Fetch-Site': 'none',
                            'Sec-Fetch-User': '?1',
                            'Upgrade-Insecure-Requests': '1',
                            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
                        },
                        {
                            'Referer': 'https://m.bilibili.com/',
                            'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                            'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
                            'Cache-Control': 'no-cache',
                            'Pragma': 'no-cache',
                            'Sec-Fetch-Dest': 'document',
                            'Sec-Fetch-Mode': 'navigate',
                            'Sec-Fetch-Site': 'none',
                            'Upgrade-Insecure-Requests': '1',
                            'User-Agent': 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_3 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.3 Mobile/15E148 Safari/604.1',
                        },
                        {
                            'Referer': 'https://www.bilibili.com/',
                            'Accept': '*/*',
                            'Accept-Language': 'zh-CN,zh;q=0.9,en;q=0.8',
                            'User-Agent': 'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36',
                        },
                    ]
                    self.log("Bilibili 链接已识别，使用 B站专用下载策略", "info")
                    bilibili_candidates = self._build_bilibili_url_candidates(url)
                    last_error = None
                    for idx, target_url in enumerate(bilibili_candidates, start=1):
                        try:
                            ie_key = self._bilibili_ie_key_for_url(target_url)
                            self.log(f"Bilibili URL {idx}/{len(bilibili_candidates)}: {target_url}", "info")
                            if ie_key:
                                self.log(f"Bilibili 强制 extractor: {ie_key}", "info")
                            result = _run_non_youtube_retry(
                                bilibili_attempt_headers,
                                'Bilibili',
                                target_url=target_url,
                                ie_key=ie_key or None,
                            )
                            if result:
                                return result
                        except Exception as e:
                            last_error = e
                            self.log(f"Bilibili URL {idx} 失败: {type(e).__name__}: {e!r}", "warning")
                    if last_error and ('412' in str(last_error) or 'Precondition Failed' in str(last_error)):
                        self.log("Bilibili 返回 412：建议配置下载器代理或上传登录后的 B站 cookies 后重试。", "error")
                    if last_error:
                        raise last_error
                    return None

                if is_instagram:
                    base_ydl_opts.setdefault('http_headers', {})['Referer'] = 'https://www.instagram.com/'
                    base_ydl_opts.setdefault('http_headers', {})['User-Agent'] = 'Mozilla/5.0 (iPhone; CPU iPhone OS 17_3 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.3 Mobile/15E148 Safari/604.1'

                with yt_dlp.YoutubeDL(base_ydl_opts) as ydl:
                    info = ydl.extract_info(url, download=True)
                    return self._process_info(ydl, info)

            # YouTube
            last_error = None
            for combo in youtube_client_combos:
                self.log(f"尝试组合: {combo or 'default'}", "info")
                # Shallow copy is safer for objects like logger
                current_opts = base_ydl_opts.copy()
                if combo:
                    # Keep extractor args conservative: forcing player_skip(webpage,configs)
                    # may require extra account signals (e.g. data_sync_id) and reduce robustness.
                    current_opts['extractor_args'] = {
                        'youtube': {
                            'player_client': combo,
                        }
                    }
                
                try:
                    with yt_dlp.YoutubeDL(current_opts) as ydl:
                        info = ydl.extract_info(url, download=True)
                        if info:
                            return self._process_info(ydl, info)
                except Exception as e:
                    last_error = e
                    if "Sign in to confirm" in str(e):
                        self.log(f"组合 {combo} 被拦截 (Sign in)。", "warning")
                        continue
                    else:
                        self.log(f"组合 {combo} 失败: {type(e).__name__}: {e!r}", "warning")
                        continue

            # Fallback 1: retry once with relaxed YouTube defaults to avoid player-client/PO-token issues.
            if last_error:
                self.log("YouTube 首轮失败，尝试默认客户端重试（保持最高画质策略）...", "warning")
                relaxed_opts = base_ydl_opts.copy()
                try:
                    with yt_dlp.YoutubeDL(relaxed_opts) as ydl:
                        info = ydl.extract_info(url, download=True)
                        if info:
                            return self._process_info(ydl, info)
                except Exception as e:
                    last_error = e
                    self.log(f"默认客户端重试失败: {type(e).__name__}: {e!r}", "warning")

            # Fallback 2: retry without proxy/cookies to avoid bad cookie/proxy failures.
            if last_error and (proxy or cookies_file or cookies_from_browser):
                self.log("YouTube 首轮失败，降级重试（不使用代理/Cookies）...", "warning")
                fallback_opts = base_ydl_opts.copy()
                fallback_opts.pop('proxy', None)
                fallback_opts.pop('cookiefile', None)
                fallback_opts.pop('cookiesfrombrowser', None)

                try:
                    with yt_dlp.YoutubeDL(fallback_opts) as ydl:
                        info = ydl.extract_info(url, download=True)
                        if info:
                            return self._process_info(ydl, info)
                except Exception as e:
                    last_error = e
                    self.log(f"降级直连失败: {type(e).__name__}: {e!r}", "warning")
            
            if last_error:
                raise last_error
            return None

        except Exception as e:
            if (
                "Sign in to confirm you're not a bot" in str(e)
                or "Use --cookies-from-browser or --cookies" in str(e)
                or "login required" in str(e).lower()
                or "requires authentication" in str(e).lower()
            ):
                platform = self.get_last_source_platform()
                platform_label = self.source_platform_label(platform)
                if self.last_cookies_supplied:
                    if platform == "youtube":
                        message = (
                            "YouTube 仍要求登录验证：已检测到 Cookies，但 Cookies 可能已失效或当前出口/IP 被风控。"
                            "请重新导出最新 Cookies 后重试，必要时更换网络出口。"
                        )
                    else:
                        message = (
                            f"{platform_label} 仍要求登录验证：已检测到 Cookies，但 Cookies 可能已失效"
                            "或当前出口/IP 被限制。请重新导出该平台最新 Cookies 后重试。"
                        )
                    self.log(message, "error")
                else:
                    self.log(
                        f"{platform_label} 需要登录态 Cookies 才能继续下载。请先更新 cookies.txt 后重试。",
                        "error"
                    )
            else:
                self.log(f"下载最终失败: {e}", "error")
            return None
        finally:
            if final_cookies_path and final_cookies_path != cookies_file and os.path.exists(final_cookies_path):
                try: os.remove(final_cookies_path)
                except Exception: pass

    def _process_info(self, ydl, info):
        if info is None:
            return None

        try:
            requested_formats = info.get('requested_formats')
            if isinstance(requested_formats, list) and requested_formats:
                selected = []
                for fmt in requested_formats:
                    if not isinstance(fmt, dict):
                        continue
                    fid = str(fmt.get('format_id') or '?')
                    fext = str(fmt.get('ext') or '?')
                    fw = fmt.get('width') or '?'
                    fh = fmt.get('height') or '?'
                    vcodec = str(fmt.get('vcodec') or '?')
                    acodec = str(fmt.get('acodec') or '?')
                    selected.append(f"{fid}:{fext}:{fw}x{fh}:v={vcodec}:a={acodec}")
                if selected:
                    self.log(f"yt-dlp 选中流: {' | '.join(selected)}", "info")
        except Exception:
            pass

        self.last_download_metadata = self._extract_download_metadata(info)
        if self._source_platform_override:
            self.last_download_metadata['source_platform'] = self._source_platform_override
        if self._assume_streaming_compatible:
            self.last_download_metadata['assume_streaming_compatible'] = True

        filename = ydl.prepare_filename(info)
        final_path = filename
        if os.path.exists(filename):
            self.last_download_path = filename
            return filename
        base, ext = os.path.splitext(filename)
        if ext != '.mp4':
            mp4_filename = base + '.mp4'
            if os.path.exists(mp4_filename):
                final_path = mp4_filename
                self.last_download_path = mp4_filename
                return mp4_filename
        self.last_download_path = final_path
        return final_path

    def _extract_download_metadata(self, info):
        if not isinstance(info, dict):
            return {}

        def _as_positive_int(value):
            try:
                iv = int(value)
                return iv if iv > 0 else None
            except Exception:
                return None

        title = str(info.get('title') or '').strip()
        source_url = str(
            info.get('webpage_url')
            or info.get('original_url')
            or info.get('url')
            or ''
        ).strip()

        width = _as_positive_int(info.get('width'))
        height = _as_positive_int(info.get('height'))

        requested_formats = info.get('requested_formats')
        if isinstance(requested_formats, list):
            for fmt in requested_formats:
                if not isinstance(fmt, dict):
                    continue
                f_w = _as_positive_int(fmt.get('width'))
                f_h = _as_positive_int(fmt.get('height'))
                vcodec = str(fmt.get('vcodec') or '').lower()
                if f_w and f_h and vcodec not in ('none', ''):
                    width = f_w
                    height = f_h
                    break

        resolution = ''
        if width and height:
            resolution = f"{width}x{height}"
        else:
            format_note = str(info.get('format_note') or '').strip()
            resolution = format_note if format_note else ''

        return {
            'title': title,
            'source_url': source_url,
            'resolution': resolution,
        }

    def _probe_media_streams(self, file_path):
        """Use ffprobe to inspect media streams for Telegram compatibility decisions."""
        _, ffprobe_path = self._ensure_ffmpeg_tools()
        ffprobe = ffprobe_path or 'ffprobe'
        cmd = [
            ffprobe,
            '-v', 'error',
            '-print_format', 'json',
            '-show_streams',
            '-show_format',
            file_path,
        ]
        try:
            result = _run_subprocess_with_timeout(
                cmd,
                capture_output=True,
                text=True,
                check=True,
                timeout=_FFPROBE_TIMEOUT_SECONDS,
            )
            data = json.loads(result.stdout or '{}')
            streams = data.get('streams') or []
            format_info = data.get('format') or {}

            video_stream = None
            audio_stream = None
            for s in streams:
                codec_type = (s.get('codec_type') or '').lower()
                if codec_type == 'video' and video_stream is None:
                    video_stream = s
                elif codec_type == 'audio' and audio_stream is None:
                    audio_stream = s

            return {
                'video_stream': video_stream,
                'audio_stream': audio_stream,
                'vcodec': (video_stream or {}).get('codec_name'),
                'pix_fmt': (video_stream or {}).get('pix_fmt'),
                'color_range': (video_stream or {}).get('color_range'),
                'color_space': (video_stream or {}).get('color_space'),
                'color_transfer': (video_stream or {}).get('color_transfer'),
                'color_primaries': (video_stream or {}).get('color_primaries'),
                'sar': (video_stream or {}).get('sample_aspect_ratio'),
                'dar': (video_stream or {}).get('display_aspect_ratio'),
                'width': (video_stream or {}).get('width'),
                'height': (video_stream or {}).get('height'),
                'rotation': self._extract_rotation_degrees(video_stream),
                'acodec': (audio_stream or {}).get('codec_name'),
                'format_name': format_info.get('format_name'),
            }
        except subprocess.TimeoutExpired:
            self.log(f"ffprobe 分析超时（>{_FFPROBE_TIMEOUT_SECONDS}s），跳过兼容性转码", "warning")
            return None
        except Exception as e:
            self.log(f"ffprobe 分析失败，跳过兼容性转码: {e}", "warning")
            return None

    def _remux_to_mp4(self, file_path: str) -> str:
        if not file_path or not os.path.exists(file_path):
            return ""
        base, ext = os.path.splitext(file_path)
        if ext.lower() == '.mp4':
            return file_path

        probe = None
        try:
            probe = self._probe_media_streams(file_path)
        except Exception:
            probe = None
        fmt = (probe or {}).get('format_name') or ''
        fmt_lower = fmt.lower()
        if any(token in fmt_lower for token in ('mp4', 'mov', 'isom', 'm4a', '3gp', '3g2')):
            target_path = self._unique_path(base + '.mp4')
            try:
                os.replace(file_path, target_path)
                self.last_download_path = target_path
                return target_path
            except Exception as rename_err:
                self.log(f"重命名为 mp4 失败，继续尝试重封装: {rename_err}", "warning")

        ffmpeg_path, _ = self._ensure_ffmpeg_tools()
        if not ffmpeg_path:
            return ""

        target_path = self._unique_path(base + '.mp4')
        cmd = [
            ffmpeg_path,
            '-y',
            '-i', file_path,
            '-map', '0:v:0',
            '-map', '0:a:0?',
            '-c:v', 'copy',
            '-c:a', 'copy',
            '-movflags', '+faststart',
            target_path,
        ]
        try:
            _run_subprocess_with_timeout(
                cmd,
                check=True,
                capture_output=True,
                text=True,
                timeout=_FFMPEG_REMUX_TIMEOUT_SECONDS,
            )
            if os.path.exists(target_path) and os.path.getsize(target_path) > 0:
                self.last_download_path = target_path
                return target_path
        except subprocess.TimeoutExpired:
            _safe_remove_partial_file(target_path)
            self.log(f"重封装 mp4 超时（>{_FFMPEG_REMUX_TIMEOUT_SECONDS}s），已取消", "warning")
        except subprocess.CalledProcessError as e:
            _safe_remove_partial_file(target_path)
            err_text = (e.stderr or e.stdout or '').strip()
            if err_text:
                tail = '\n'.join(err_text.splitlines()[-8:])
                self.log(f"重封装 mp4 失败，ffmpeg 输出(末尾): {tail}", "warning")
        except Exception as e:
            _safe_remove_partial_file(target_path)
            self.log(f"重封装 mp4 失败: {e}", "warning")
        return ""

    def _extract_rotation_degrees(self, video_stream):
        if not isinstance(video_stream, dict):
            return 0

        def _to_int(v):
            try:
                return int(round(float(v)))
            except Exception:
                return 0

        tags = video_stream.get('tags') or {}
        if isinstance(tags, dict) and 'rotate' in tags:
            deg = _to_int(tags.get('rotate'))
            if deg:
                return deg

        for side_data in video_stream.get('side_data_list') or []:
            if not isinstance(side_data, dict):
                continue
            if 'rotation' in side_data:
                deg = _to_int(side_data.get('rotation'))
                if deg:
                    return deg

        return 0

    def _maybe_make_telegram_compatible(self, file_path, force=False):
        """Transcode to Telegram-friendly H.264/AAC MP4 when stream codec is likely incompatible."""
        if not file_path or not os.path.exists(file_path):
            return file_path

        probe = self._probe_media_streams(file_path)
        probe_missing = False
        if not probe:
            if not force:
                return file_path
            probe_missing = True
            video_stream = {}
            audio_stream = None
            vcodec = ''
            pix_fmt = ''
            color_range = ''
            sar = ''
            dar = ''
            width = 0
            height = 0
            rotation_degrees = 0
        else:
            video_stream = probe.get('video_stream')
            audio_stream = probe.get('audio_stream')
            vcodec = (probe.get('vcodec') or '').lower()
            pix_fmt = (probe.get('pix_fmt') or '').lower()
            color_range = (probe.get('color_range') or '').lower()
            sar = str(probe.get('sar') or '').strip()
            dar = str(probe.get('dar') or '').strip()
            width = int(probe.get('width') or 0)
            height = int(probe.get('height') or 0)
            rotation_degrees = int(probe.get('rotation') or 0)

        if not video_stream and not force:
            self.log("检测到文件无视频流，无法修复为可播放视频。", "warning")
            return file_path

        def _parse_ratio(ratio_text):
            t = str(ratio_text or '').strip()
            if not t or t in ('N/A', 'unknown', '0:1'):
                return None
            sep = ':' if ':' in t else ('/' if '/' in t else None)
            if sep:
                try:
                    left, right = t.split(sep, 1)
                    left_v = float(left)
                    right_v = float(right)
                    if right_v == 0:
                        return None
                    return left_v / right_v
                except Exception:
                    return None
            try:
                value = float(t)
                return value if value > 0 else None
            except Exception:
                return None

        def _round_even(value):
            try:
                v = int(round(float(value)))
            except Exception:
                v = 0
            if v < 2:
                v = 2
            if v % 2 != 0:
                v += 1
            return v

        def _is_reasonable_ratio(value, *, low=0.25, high=4.0):
            if value is None:
                return False
            try:
                v = float(value)
            except Exception:
                return False
            return low <= v <= high

        def _normalized_rotation_deg(value):
            try:
                return int(value) % 360
            except Exception:
                return 0

        def _rotation_filter_and_dimensions(w, h, rot):
            rot_n = _normalized_rotation_deg(rot)
            if rot_n == 90:
                return 'transpose=clock', h, w
            if rot_n == 270:
                return 'transpose=cclock', h, w
            if rot_n == 180:
                return 'hflip,vflip', w, h
            return '', w, h

        def _display_ratio_from_dimensions(w, h, s_ratio):
            if w <= 0 or h <= 0:
                return None
            ratio = float(w) / float(h)
            if _is_reasonable_ratio(s_ratio):
                ratio = ratio * float(s_ratio)
            return ratio if _is_reasonable_ratio(ratio, low=0.2, high=5.0) else None

        def _cap_dimensions_for_telegram(w, h, max_long_side=1920):
            if not w or not h:
                return w, h
            long_side = max(w, h)
            if long_side <= max_long_side:
                return w, h
            scale_ratio = float(max_long_side) / float(long_side)
            return _round_even(float(w) * scale_ratio), _round_even(float(h) * scale_ratio)

        source_is_full_range = pix_fmt.startswith('yuvj') or color_range in ('pc', 'jpeg', 'full')
        scale_range_options = ':in_range=pc:out_range=tv' if source_is_full_range else ':out_range=tv'

        def _scale_filter(width_expr, height_expr):
            return f"scale={width_expr}:{height_expr}{scale_range_options}"

        def _build_ratio_locked_filter(target_ratio, fallback_w, fallback_h):
            safe_w = _round_even(fallback_w or width or 1280)
            safe_h = _round_even(fallback_h or height or 720)
            safe_w, safe_h = _cap_dimensions_for_telegram(safe_w, safe_h)

            if not _is_reasonable_ratio(target_ratio, low=0.2, high=5.0):
                return f"{_scale_filter(safe_w, safe_h)},setsar=1", safe_w, safe_h

            by_width_h = _round_even(float(safe_w) / float(target_ratio))
            by_height_w = _round_even(float(safe_h) * float(target_ratio))

            cand1_w, cand1_h = safe_w, max(2, by_width_h)
            cand2_w, cand2_h = max(2, by_height_w), safe_h

            err1 = abs((float(cand1_w) / float(cand1_h)) - float(target_ratio))
            err2 = abs((float(cand2_w) / float(cand2_h)) - float(target_ratio))

            if err1 <= err2:
                target_w_local, target_h_local = cand1_w, cand1_h
            else:
                target_w_local, target_h_local = cand2_w, cand2_h

            return (
                f"{_scale_filter(target_w_local, target_h_local)},setsar=1",
                target_w_local,
                target_h_local,
            )

        def _build_safe_filter(rotate_filter='', src_w=0, src_h=0):
            # Build deterministic scale target in Python.
            # Important: do NOT trust DAR for scaling, because bad DAR metadata can permanently bake stretch.
            filter_parts = []
            if rotate_filter:
                filter_parts.append(rotate_filter)

            if src_w <= 0 or src_h <= 0:
                filter_parts.append(_scale_filter("'trunc(iw/2)*2'", "'trunc(ih/2)*2'"))
                filter_parts.append('setsar=1')
                return ','.join(filter_parts), None, None

            if _is_reasonable_ratio(sar_ratio) and abs(float(sar_ratio) - 1.0) > 0.01:
                display_w = float(src_w) * sar_ratio
                display_h = float(src_h)
            else:
                display_w = float(src_w)
                display_h = float(src_h)

            target_w = _round_even(display_w)
            target_h = _round_even(display_h)
            target_w, target_h = _cap_dimensions_for_telegram(target_w, target_h)
            filter_parts.append(_scale_filter(target_w, target_h))
            filter_parts.append('setsar=1')
            filt = ','.join(filter_parts)
            return filt, target_w, target_h

        def _build_capped_filter(max_long_side, rotate_filter='', src_w=0, src_h=0):
            if not src_w or not src_h or max_long_side <= 0:
                return _build_safe_filter(rotate_filter, src_w, src_h)

            long_side = max(src_w, src_h)
            if long_side <= max_long_side:
                return _build_safe_filter(rotate_filter, src_w, src_h)

            scale_ratio = float(max_long_side) / float(long_side)
            target_w_local = _round_even(float(src_w) * scale_ratio)
            target_h_local = _round_even(float(src_h) * scale_ratio)

            filter_parts = []
            if rotate_filter:
                filter_parts.append(rotate_filter)
            filter_parts.append(_scale_filter(target_w_local, target_h_local))
            filter_parts.append('setsar=1')
            return ','.join(filter_parts), target_w_local, target_h_local

        # Telegram clients are most stable with H.264 + yuv420p and square pixels in MP4.
        sar_ratio = _parse_ratio(sar)
        dar_ratio = _parse_ratio(dar)
        rotate_filter, effective_w, effective_h = _rotation_filter_and_dimensions(
            width,
            height,
            rotation_degrees,
        )
        coded_ratio = (float(effective_w) / float(effective_h)) if effective_w > 0 and effective_h > 0 else None

        sar_is_non_square = bool(sar_ratio and abs(sar_ratio - 1.0) > 0.01)
        dar_mismatch_coded = bool(
            dar_ratio and coded_ratio and abs(dar_ratio - coded_ratio) / coded_ratio > 0.03
        )

        needs_transcode = (
            (vcodec != 'h264')
            or (pix_fmt != 'yuv420p')
            or source_is_full_range
            or sar_is_non_square
            or dar_mismatch_coded
            or (_normalized_rotation_deg(rotation_degrees) != 0)
        )
        if force:
            needs_transcode = True
        if not needs_transcode:
            return file_path

        safe_filter, target_w, target_h = _build_safe_filter(rotate_filter, effective_w, effective_h)
        source_display_ratio = _display_ratio_from_dimensions(effective_w, effective_h, sar_ratio)

        base, _ = os.path.splitext(file_path)
        fixed_path = base + '.tgfix.mp4'

        def _build_transcode_cmd(vf_filter, output_path, preset='veryfast', crf='20', audio_optional=False):
            cmd_local = [
                self.ffmpeg_path or 'ffmpeg', '-y',
                '-noautorotate',
                '-i', file_path,
                '-map', '0:v:0',
                '-c:v', 'libx264',
                '-preset', preset,
                '-crf', str(crf),
                # Normalize dimensions and clear ratio metadata for stable Telegram playback.
                '-vf', vf_filter,
                '-pix_fmt', 'yuv420p',
                '-profile:v', 'high',
                '-colorspace', 'bt709',
                '-color_primaries', 'bt709',
                '-color_trc', 'bt709',
                '-color_range', 'tv',
                '-x264-params', 'colorprim=bt709:transfer=bt709:colormatrix=bt709:range=tv',
                '-metadata:s:v:0', 'rotate=0',
                '-movflags', '+faststart',
            ]

            if audio_stream or audio_optional:
                audio_map = '0:a:0' if audio_stream else '0:a?'
                cmd_local.extend(['-map', audio_map, '-c:a', 'aac', '-b:a', '192k'])
            else:
                cmd_local.extend(['-an'])

            cmd_local.append(output_path)
            return cmd_local

        cmd = _build_transcode_cmd(safe_filter, fixed_path, audio_optional=probe_missing)

        try:
            target_desc = f"{target_w}x{target_h}" if target_w and target_h else 'auto-even'
            self.log(
                f"检测到视频兼容性风险(vcodec={vcodec or 'unknown'}, pix_fmt={pix_fmt or 'unknown'}, sar={sar or 'unknown'}, dar={dar or 'unknown'}, rotate={rotation_degrees}, target={target_desc})，开始转码为 Telegram 兼容格式...",
                "warning"
            )
            _run_subprocess_with_timeout(
                cmd,
                check=True,
                capture_output=True,
                text=True,
                timeout=_FFMPEG_TRANSCODE_TIMEOUT_SECONDS,
            )
            if os.path.exists(fixed_path) and os.path.getsize(fixed_path) > 0:
                fixed_probe = self._probe_media_streams(fixed_path)
                if fixed_probe and source_display_ratio:
                    out_w = int(fixed_probe.get('width') or 0)
                    out_h = int(fixed_probe.get('height') or 0)
                    out_sar = _parse_ratio(fixed_probe.get('sar'))
                    fixed_display_ratio = _display_ratio_from_dimensions(out_w, out_h, out_sar)
                    ratio_drift = None
                    if fixed_display_ratio and source_display_ratio:
                        ratio_drift = abs(fixed_display_ratio - source_display_ratio) / source_display_ratio

                    if ratio_drift is not None and ratio_drift > 0.03:
                        locked_filter, lock_w, lock_h = _build_ratio_locked_filter(
                            source_display_ratio,
                            target_w,
                            target_h,
                        )
                        retry_path = base + '.tgfix2.mp4'
                        retry_cmd = _build_transcode_cmd(locked_filter, retry_path, audio_optional=probe_missing)

                        self.log(
                            f"检测到转码后比例偏差({ratio_drift * 100:.2f}%)，启用二次比例锁定转码({lock_w}x{lock_h})...",
                            "warning",
                        )

                        try:
                            _run_subprocess_with_timeout(
                                retry_cmd,
                                check=True,
                                capture_output=True,
                                text=True,
                                timeout=_FFMPEG_TRANSCODE_TIMEOUT_SECONDS,
                            )
                            if os.path.exists(retry_path) and os.path.getsize(retry_path) > 0:
                                self.log(f"二次比例锁定转码完成: {os.path.basename(retry_path)}", "success")
                                return retry_path
                            self.log("二次比例锁定未产出有效文件，回退首轮转码结果。", "warning")
                        except subprocess.TimeoutExpired:
                            _safe_remove_partial_file(retry_path)
                            self.log(
                                f"二次比例锁定转码超时（>{_FFMPEG_TRANSCODE_TIMEOUT_SECONDS}s），回退首轮转码结果。",
                                "warning",
                            )
                        except subprocess.CalledProcessError as retry_error:
                            _safe_remove_partial_file(retry_path)
                            retry_err = (retry_error.stderr or retry_error.stdout or '').strip()
                            if retry_err:
                                tail = '\n'.join(retry_err.splitlines()[-8:])
                                self.log(f"二次比例锁定转码失败，ffmpeg 输出(末尾): {tail}", "warning")
                            self.log(f"二次比例锁定转码失败，回退首轮转码结果: {retry_error}", "warning")
                        except Exception as retry_error:
                            _safe_remove_partial_file(retry_path)
                            self.log(f"二次比例锁定转码失败，回退首轮转码结果: {retry_error}", "warning")

                self.log(f"兼容性转码完成: {os.path.basename(fixed_path)}", "success")
                return fixed_path
            self.log("兼容性转码未产出有效文件，继续使用原文件。", "warning")
            return file_path
        except subprocess.TimeoutExpired:
            _safe_remove_partial_file(fixed_path)
            self.log(
                f"兼容性转码超时（>{_FFMPEG_TRANSCODE_TIMEOUT_SECONDS}s），继续使用原文件。",
                "warning",
            )
            return file_path
        except subprocess.CalledProcessError as e:
            _safe_remove_partial_file(fixed_path)
            ffmpeg_err = (e.stderr or e.stdout or '').strip()
            if ffmpeg_err:
                tail = '\n'.join(ffmpeg_err.splitlines()[-10:])
                self.log(f"兼容性转码失败，ffmpeg 输出(末尾): {tail}", "warning")

            # Fallback ladder for difficult sources (AV1/HDR/4K): simplify params and progressively cap size.
            fallback_profiles = [
                ('简化参数重试', 0, 'superfast', '22'),
                ('降级到 2160 长边', 2160, 'superfast', '23'),
                ('降级到 1080 长边', 1080, 'veryfast', '23'),
            ]

            for label, cap_side, preset, crf in fallback_profiles:
                fallback_filter, cap_w, cap_h = _build_capped_filter(cap_side, rotate_filter, effective_w, effective_h)
                if fallback_filter == safe_filter and preset == 'veryfast' and str(crf) == '20':
                    continue

                suffix = f"cap{cap_side}" if cap_side else 'retry'
                fallback_path = base + f'.tgfix_{suffix}.mp4'
                fallback_cmd = _build_transcode_cmd(
                    fallback_filter,
                    fallback_path,
                    preset=preset,
                    crf=crf,
                    audio_optional=probe_missing,
                )
                try:
                    self.log(
                        f"兼容性转码开始保底重试: {label} ({cap_w}x{cap_h}, preset={preset}, crf={crf})",
                        "warning",
                    )
                    _run_subprocess_with_timeout(
                        fallback_cmd,
                        check=True,
                        capture_output=True,
                        text=True,
                        timeout=_FFMPEG_TRANSCODE_TIMEOUT_SECONDS,
                    )
                    if os.path.exists(fallback_path) and os.path.getsize(fallback_path) > 0:
                        self.log(f"兼容性保底转码成功: {os.path.basename(fallback_path)}", "success")
                        return fallback_path
                except subprocess.TimeoutExpired:
                    _safe_remove_partial_file(fallback_path)
                    self.log(
                        f"兼容性保底转码超时({label}, >{_FFMPEG_TRANSCODE_TIMEOUT_SECONDS}s)，跳过该档位。",
                        "warning",
                    )
                except subprocess.CalledProcessError as fallback_err:
                    _safe_remove_partial_file(fallback_path)
                    fallback_text = (fallback_err.stderr or fallback_err.stdout or '').strip()
                    if fallback_text:
                        tail = '\n'.join(fallback_text.splitlines()[-8:])
                        self.log(f"兼容性保底转码失败({label})，ffmpeg 输出(末尾): {tail}", "warning")
                except Exception as fallback_err:
                    _safe_remove_partial_file(fallback_path)
                    self.log(f"兼容性保底转码失败({label}): {fallback_err}", "warning")

            self.log(f"兼容性转码失败，继续使用原文件: {e}", "warning")
            return file_path
        except Exception as e:
            _safe_remove_partial_file(fixed_path)
            self.log(f"兼容性转码失败，继续使用原文件: {e}", "warning")
            return file_path

    # Redirect methods for yt-dlp logger interface
    def debug(self, msg):
        # Filter out too verbose debug info if needed
        if not msg.startswith('[debug] '):
             self.log(msg, "debug")
    
    def info(self, msg):
        self.log(msg, "info")

    def warning(self, msg):
        self.log(msg, "warning")

    def error(self, msg):
        self.log(msg, "error")

    def _get_quality_mode_from_config(self):
        try:
            if os.path.exists(CONFIG_FILE):
                with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
                    cfg = json.load(f)
                mode = ((cfg.get('downloader', {}) or {}).get('quality_mode') or '').strip()
                if mode in {'super_fast_720p', 'fast_compatible', 'balanced_hd', 'ultra_quality'}:
                    return mode
        except Exception:
            pass
        return 'balanced_hd'

    def _get_concurrent_fragments_from_config(self):
        # HLS/DASH fragment downloads default to a single connection in
        # yt-dlp, which throttles CDN-limited sites (e.g. huangguo m3u8) to
        # 1-3 MiB/s.  Allow parallel fragments; measured ~11 MiB/s at 8
        # workers (vs ~8 MiB/s at 4, ~2-4 MiB/s single).  Keep a ceiling to
        # avoid hammering small CDNs.
        try:
            if os.path.exists(CONFIG_FILE):
                with open(CONFIG_FILE, 'r', encoding='utf-8') as f:
                    cfg = json.load(f)
                value = int((cfg.get('downloader', {}) or {}).get('concurrent_fragments') or 0)
                if value > 0:
                    return max(1, min(16, value))
        except Exception:
            pass
        return 8

    def _resolve_concurrent_fragments(self, override=None):
        # Per-call override (e.g. the Huangguo panel) wins over the global
        # downloader.concurrent_fragments config.
        try:
            value = int(override or 0)
            if value > 0:
                return max(1, min(16, value))
        except (TypeError, ValueError):
            pass
        return self._get_concurrent_fragments_from_config()

    def _build_format_spec(self, quality_mode):
        if quality_mode == 'super_fast_720p':
            return (
                'bestvideo[height<=720][vcodec^=avc1][ext=mp4]+bestaudio[acodec^=mp4a]/'
                'bestvideo[height<=720][vcodec^=avc1]+bestaudio[ext=m4a]/'
                'best[height<=720][ext=mp4]/best[height<=720]'
            )

        if quality_mode == 'fast_compatible':
            return (
                'bestvideo[height<=1080][height>=720][vcodec^=avc1][ext=mp4]+bestaudio[acodec^=mp4a]/'
                'bestvideo[height<=1080][vcodec^=avc1][ext=mp4]+bestaudio[acodec^=mp4a]/'
                'bestvideo[height<=1080][vcodec^=avc1]+bestaudio[ext=m4a]/'
                'bestvideo[height<=1080]+bestaudio/'
                'best[height<=1080][ext=mp4]/best[height<=1080]'
            )

        if quality_mode == 'ultra_quality':
            return (
                'bestvideo[height<=4320]+bestaudio/best[height<=4320]/'
                'bestvideo[height<=4320][vcodec^=avc1][ext=mp4]+bestaudio[acodec^=mp4a]/'
                'bestvideo[height<=4320][vcodec^=avc1]+bestaudio[ext=m4a]/best'
            )

        # balanced_hd
        return (
            'bestvideo[height<=2160]+bestaudio/best[height<=2160]/'
            'bestvideo[height<=2160][vcodec^=avc1][ext=mp4]+bestaudio[acodec^=mp4a]/'
            'bestvideo[height<=2160][vcodec^=avc1]+bestaudio[ext=m4a]/best'
        )

    async def download_task(
        self,
        url,
        output_dir,
        cookies_file=None,
        cookies_from_browser=None,
        proxy=None,
        quality_mode_override=None,
        ensure_telegram_compatible=True,
    ):
        """Async wrapper for download_video."""
        loop = asyncio.get_running_loop()
        downloaded = await loop.run_in_executor(
            self.executor,
            self.download_video,
            url,
            output_dir,
            cookies_file,
            cookies_from_browser,
            proxy,
            quality_mode_override,
        )
        if not downloaded:
            return downloaded
        if ensure_telegram_compatible:
            return await loop.run_in_executor(self.executor, self._maybe_make_telegram_compatible, downloaded)
        return downloaded

# Global instance
downloader = Downloader()
