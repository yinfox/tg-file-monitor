"""黄果短剧栏目抓取与条目解析。

The module intentionally contains no scheduler or Flask imports so its parsing
behavior can be tested independently and reused by the background task.
"""
from __future__ import annotations

import html
import base64
import re
from dataclasses import dataclass
from typing import Iterable, List, Optional
from urllib.parse import urljoin, urlsplit, urlunsplit


HUANGGUO_DEFAULT_CATEGORY_URL = "https://huangguoai.io/ai-duanju/"
HUANGGUO_AI_MANJU_CATEGORY_URL = "https://huangguoai.io/ai-manju/"
# Hosts the site previously lived on. Saved configurations pointing at a
# retired host are rewritten to the current one at normalize time so old
# installs keep working without relying on the site's 301 redirects.
HUANGGUO_LEGACY_HOSTS = {
    "db6sgy.frmdvopen.cc": "huangguoai.io",
    "283.dsqqahhno.cc": "huangguoai.io",
    "cab3f.nt17g20k.cc": "huangguoai.io",
    "26d.gitiecgad.cc": "huangguoai.io",
    # Alias the site still links to from its own category pages.  It resolves
    # to a slower Cloudflare edge and intermittently fails DNS inside some
    # networks, so rewrite it to the canonical host before requesting.
    "huangguodrama.io": "huangguoai.io",
}
# The site's crypto-worker decrypts image responses with these values before
# handing the resulting JPEG/PNG bytes to the browser.
_COVER_AES_KEY = bytes((int(value) for value in "102_53_100_57_54_53_100_102_55_53_51_51_54_50_55_48".split("_")))
_COVER_AES_IV = bytes((int(value) for value in "57_55_98_54_48_51_57_52_97_98_99_50_102_98_101_49".split("_")))
_CARD_RE = re.compile(
    r'data-track-id=["\'](?P<id>\d+)["\'][^>]*'
    r'data-track-title=["\'](?P<title>.*?)["\']',
    re.IGNORECASE,
)
_DETAIL_RE = re.compile(r"/detail/(?P<id>\d+)/?", re.IGNORECASE)
# Episode anchors are matched per-tag so attribute order (href before or
# after data-ep-id) does not matter; the site switched the order in 2026-12.
_EPISODE_TAG_RE = re.compile(r"<a\b[^>]*>", re.IGNORECASE)
_EPISODE_HREF_RE = re.compile(
    r'href=["\'](?P<href>[^"\']*/video/\d+(?:/ep-\d+)?/?)["\']',
    re.IGNORECASE,
)
_EPISODE_ID_RE = re.compile(r'data-ep-id=["\'](?P<episode>\d+)["\']', re.IGNORECASE)
_VIDEO_RE = re.compile(
    r'href=["\'](?P<href>[^"\']*/video/(?P<id>\d+)/?[^"\']*)["\']',
    re.IGNORECASE,
)
_NEXT_RE = re.compile(
    r'<link[^>]+rel=["\']next["\'][^>]+href=["\'](?P<href>[^"\']+)',
    re.IGNORECASE,
)
# Series cards expose the episode the site currently offers, e.g.
# ``data-ep-base="更新至7集"`` (ongoing) or ``data-ep-base="全21集"`` (complete).
# Single-clip AI categories carry no such badge.
_CARD_EPISODE_RE = re.compile(
    r'(?:data-ep-base=["\']|hg-drama-card__episode["\'][^>]*>)'
    r'\s*(?:更新至|全|共)\s*(?P<number>\d+)\s*集',
    re.IGNORECASE,
)
_TITLE_RE = re.compile(
    r'<title[^>]*>(?P<title>.*?)</title>', re.IGNORECASE | re.DOTALL
)


@dataclass(frozen=True)
class HuangguoSeries:
    series_id: str
    title: str
    detail_url: str
    # Episodes the site currently offers (0 = unknown / single-clip item).
    latest_episode: int = 0


@dataclass(frozen=True)
class HuangguoEpisode:
    series_id: str
    series_title: str
    episode_number: int
    url: str
    title: str
    cover_url: str = ""
    category_url: str = ""


def normalize_category_url(value: str) -> str:
    raw = str(value or "").strip() or HUANGGUO_DEFAULT_CATEGORY_URL
    if not re.match(r"^https?://", raw, flags=re.IGNORECASE):
        raise ValueError("黄果短剧栏目地址必须以 http:// 或 https:// 开头。")
    parts = urlsplit(raw)
    host = (parts.netloc or "").lower()
    replacement = HUANGGUO_LEGACY_HOSTS.get(host)
    if replacement:
        parts = parts._replace(netloc=replacement)
        raw = urlunsplit(parts)
    return raw.rstrip("/") + "/"


def _absolute(base_url: str, href: str) -> str:
    joined = urljoin(base_url, html.unescape(str(href or "")).replace("\\/", "/"))
    # Rewrite legacy/alias hosts to the canonical one so detail, episode and
    # cover URLs all request the stable, fast edge.  A URL joining a legacy
    # base would otherwise inherit that host and hit its slow/flaky DNS.
    parts = urlsplit(joined)
    host = (parts.netloc or "").lower()
    replacement = HUANGGUO_LEGACY_HOSTS.get(host)
    if replacement:
        parts = parts._replace(netloc=replacement)
        joined = urlunsplit(parts)
    return joined


def _page_number_url(category_url: str, page: int) -> str:
    base = normalize_category_url(category_url)
    if page <= 1:
        return base
    return urljoin(base, f"{page}/")


def parse_category_page(text: str, page_url: str) -> List[HuangguoSeries]:
    """Extract newest series cards in page order, de-duplicated by detail id."""
    source = str(text or "")
    found: List[HuangguoSeries] = []
    seen = set()
    cards = list(_CARD_RE.finditer(source))
    for index, match in enumerate(cards):
        series_id = match.group("id")
        if series_id in seen:
            continue
        seen.add(series_id)
        title = html.unescape(match.group("title") or "").strip() or f"黄果短剧 {series_id}"
        # The episode badge lives inside the card body, so only look ahead to
        # the next card start (bounded for the last card on the page).
        window_end = cards[index + 1].start() if index + 1 < len(cards) else min(len(source), match.end() + 2000)
        episode_match = _CARD_EPISODE_RE.search(source[match.end():window_end])
        latest_episode = int(episode_match.group("number")) if episode_match else 0
        found.append(HuangguoSeries(
            series_id, title, _absolute(page_url, f"/detail/{series_id}/"), latest_episode,
        ))

    # Fallback for markup changes: JSON-LD/detail links still expose stable IDs.
    if not found:
        for match in _DETAIL_RE.finditer(source):
            series_id = match.group("id")
            if series_id in seen:
                continue
            seen.add(series_id)
            found.append(HuangguoSeries(series_id, f"黄果短剧 {series_id}", _absolute(page_url, match.group(0))))
    return found


def parse_next_page(text: str, page_url: str) -> Optional[str]:
    match = _NEXT_RE.search(str(text or ""))
    if not match:
        return None
    return _absolute(page_url, match.group("href"))


def parse_detail_cover_url(text: str, detail_url: str, series_title: str = "") -> str:
    """Extract the detail page's usable cover URL.

    The site's ``og:image`` currently points to an empty preview host, while
    the visible detail cover is in an ``img[data-src]`` tag on ``pic.vjxyrj``.
    Prefer the title-matching lazy image and fall back to any non-placeholder
    image before considering ``og:image``.
    """
    source = str(text or "")
    wanted = html.unescape(str(series_title or "")).strip().casefold()
    candidates = []
    for tag in re.findall(r"<img\b[^>]*>", source, flags=re.IGNORECASE):
        # Lazy-loaded detail covers put the real URL in data-src while src is
        # only the placeholder; prefer data-src explicitly.
        src_match = re.search(r"data-src=[\"']([^\"']+)[\"']", tag, flags=re.IGNORECASE)
        if not src_match:
            src_match = re.search(r"src=[\"']([^\"']+)[\"']", tag, flags=re.IGNORECASE)
        if not src_match:
            continue
        raw_url = html.unescape(src_match.group(1)).replace("\\u0026", "&").replace("\\/", "/")
        if not raw_url or "cover-placeholder" in raw_url.lower() or not re.search(r"\.(?:jpe?g|png|webp)(?:[?#]|$)", raw_url, flags=re.IGNORECASE):
            continue
        alt_match = re.search(r"alt=[\"']([^\"']*)[\"']", tag, flags=re.IGNORECASE)
        alt = html.unescape(alt_match.group(1) if alt_match else "").strip().casefold()
        width_match = re.search(r"width=[\"'](\d+)[\"']", tag, flags=re.IGNORECASE)
        width = int(width_match.group(1)) if width_match else 0
        score = (1 if alt and wanted and (wanted in alt or alt in wanted) else 0, 1 if width and width <= 240 else 0)
        candidates.append((score, _absolute(detail_url, raw_url)))
    if candidates:
        candidates.sort(key=lambda item: item[0], reverse=True)
        return candidates[0][1]
    og_match = re.search(
        r"<meta\b[^>]+property=[\"']og:image[\"'][^>]+content=[\"']([^\"']+)",
        source,
        flags=re.IGNORECASE,
    )
    return _absolute(detail_url, og_match.group(1)) if og_match else ""


def decrypt_cover_bytes(content: bytes) -> bytes:
    """Decode the AES-CBC image payload used by the Huangguo CDN."""
    raw = bytes(content or b"")
    if not raw:
        return b""
    # Allow a future/plain CDN response without requiring decryption.
    if raw.startswith((b"\xff\xd8\xff", b"\x89PNG", b"RIFF", b"GIF8", b"BM")):
        return raw
    try:
        from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    except ImportError as exc:
        raise RuntimeError("缺少 cryptography，无法解密黄果短剧封面") from exc
    decryptor = Cipher(algorithms.AES(_COVER_AES_KEY), modes.CBC(_COVER_AES_IV)).decryptor()
    plaintext = decryptor.update(raw) + decryptor.finalize()
    # Some CDN generations return the decrypted image bytes directly with
    # PKCS#7-style padding; older ones wrapped those bytes in Base64 text.
    plaintext = plaintext.rstrip(b"\x00")
    if plaintext.startswith((b"\xff\xd8\xff", b"\x89PNG", b"RIFF", b"GIF8", b"BM")):
        pad_len = plaintext[-1] if plaintext and plaintext[-1] <= 16 else 0
        if pad_len and plaintext.endswith(bytes([pad_len]) * pad_len):
            plaintext = plaintext[:-pad_len]
        return plaintext
    encoded = plaintext.strip()
    if not encoded:
        raise ValueError("黄果短剧封面解密结果为空")
    try:
        return base64.b64decode(encoded, validate=True)
    except Exception as exc:
        raise ValueError("黄果短剧封面解密结果不是有效图片编码") from exc


def parse_detail_episodes(
    text: str,
    detail_url: str,
    series: HuangguoSeries,
    cover_url: str = "",
    category_url: str = "",
) -> List[HuangguoEpisode]:
    source = str(text or "")
    found: List[HuangguoEpisode] = []
    seen = set()
    title_match = _TITLE_RE.search(source)
    page_title = html.unescape(title_match.group("title") or "").strip() if title_match else ""
    series_title = series.title or page_title or f"黄果短剧 {series.series_id}"
    for tag in _EPISODE_TAG_RE.finditer(source):
        text_tag = tag.group(0)
        href_match = _EPISODE_HREF_RE.search(text_tag)
        id_match = _EPISODE_ID_RE.search(text_tag)
        if not href_match or not id_match:
            continue
        number = int(id_match.group("episode"))
        href = _absolute(detail_url, href_match.group("href"))
        key = (number, href)
        if key in seen:
            continue
        seen.add(key)
        found.append(HuangguoEpisode(
            series_id=series.series_id,
            series_title=series_title,
            episode_number=number,
            url=href,
            title=f"{series_title} 第{number}集",
            cover_url=cover_url,
            category_url=category_url,
        ))
    # Single-video categories expose one playable video
    # instead of the short-drama episode list. Treat the detail's own video
    # URL as episode 1 while ignoring related-video links on the same page.
    if not found:
        wanted_id = str(series.series_id or "").strip()
        for match in _VIDEO_RE.finditer(source):
            if str(match.group("id") or "").strip() != wanted_id:
                continue
            href = _absolute(detail_url, match.group("href"))
            found.append(HuangguoEpisode(
                series_id=series.series_id,
                series_title=series_title,
                episode_number=1,
                url=href,
                title=series_title,
                cover_url=cover_url,
                category_url=category_url,
            ))
            break
    found.sort(key=lambda item: item.episode_number)
    return found


def iter_page_urls(category_url: str, max_pages: int) -> Iterable[str]:
    limit = max(1, min(int(max_pages or 1), 100))
    for page in range(1, limit + 1):
        yield _page_number_url(category_url, page)


# ---------------------------------------------------------------------------
# Playback resolution
#
# Since 2026-11 the video pages no longer expose a playable <video src>: the
# embed page is populated by JS via ``POST /api/videos/<id>[/episodes/<ep>]/playback``
# which returns a signed HLS manifest. Feeding the page URL to yt-dlp only
# yields ``ERROR: Unsupported URL``. Resolve the stream URL ourselves and hand
# the m3u8 (segments/key carry their own auth_key signatures) to yt-dlp.
# ---------------------------------------------------------------------------
_PLAYBACK_VIDEO_URL_RE = re.compile(
    r"/(?:video|videos)/(?P<id>\d+)(?:/ep(?:isode)?[-_/]?(?P<ep>\d+))?/?(?:[?#].*)?$",
    re.IGNORECASE,
)

_PLAYBACK_UA = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "Chrome/122 Safari/537.36"
)


def extract_playback_ids(episode_url: str) -> Optional[tuple]:
    """Return (video_id, episode_number_or_None) for a /video/<id>[/ep-N]/ URL."""
    match = _PLAYBACK_VIDEO_URL_RE.search(str(episode_url or "").strip())
    if not match:
        return None
    ep = match.group("ep")
    return match.group("id"), (int(ep) if ep else None)


def build_playback_api_url(origin: str, video_id: str, episode: Optional[int] = None) -> str:
    base = f"{origin.rstrip('/')}/api/videos/{video_id}"
    if episode:
        base += f"/episodes/{int(episode)}"
    return base + "/playback"


def resolve_playback_stream_url(
    episode_url: str,
    *,
    proxy: str = "",
    timeout: int = 20,
    http_get=None,
    http_post=None,
) -> str:
    """Resolve a Huangguo video page URL to a signed HLS (m3u8) stream URL.

    Returns an empty string when the URL is not a video page or the playback
    API cannot be reached; callers should fall back to the original URL.
    ``http_get``/``http_post`` are injectable for tests (default: requests).
    """
    ids = extract_playback_ids(episode_url)
    if not ids:
        return ""
    video_id, episode = ids
    if http_get is None or http_post is None:
        import requests  # lazy import keeps the module light for unit tests

        http_get = http_get or requests.get
        http_post = http_post or requests.post
    proxies = {"http": proxy, "https": proxy} if proxy else None
    headers = {"User-Agent": _PLAYBACK_UA, "Referer": episode_url}
    parts = urlsplit(episode_url)
    origin = f"{parts.scheme}://{parts.netloc}"
    try:
        # Mirror hosts rotate often; follow redirects to the live origin.
        resp = http_get(episode_url, headers=headers, timeout=timeout,
                        allow_redirects=True, proxies=proxies)
        final = urlsplit(getattr(resp, "url", "") or episode_url)
        if final.scheme and final.netloc:
            origin = f"{final.scheme}://{final.netloc}"
    except Exception:
        pass
    api_url = build_playback_api_url(origin, video_id, episode)
    try:
        resp = http_post(
            api_url,
            json={},
            headers={
                **headers,
                "Origin": origin,
                "Content-Type": "application/json",
            },
            timeout=timeout,
            proxies=proxies,
        )
        payload = resp.json()
    except Exception:
        return ""
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict):
        return ""
    streams = data.get("streams") or {}
    for key in ("main", "hevc", "preview"):
        url = str(streams.get(key) or "").strip()
        if url.startswith("http"):
            return url
    return ""
