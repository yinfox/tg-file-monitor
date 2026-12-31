# -*- coding: utf-8 -*-
"""播放代理模块（Redia 风格）

功能：
- 为每个 Emby 入口起一个 HTTP 代理端口，反代 Emby；拦截播放请求并 302 到网盘直链
- filepath_mapping 路径映射：`/本地挂载前缀/ => 115账号名` 或 `源账号 >> 播放账号`
- 115 直链：路径解析（逐级列目录，带缓存）→ pickcode → download_url（带 TTL 缓存）
- 跨号秒传播放：主号资源在小号播放目录秒传一份副本，用小号出直链；副本登记后定时清理
- 配置完全独立：playback_proxy.accounts_115，与监控用的 115_cookie / 115_secondary_cookie 互不干扰
"""

import json
import logging
import os
import queue
import random
import re
import threading
import time
from functools import lru_cache
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, urlsplit

import requests
from requests.adapters import HTTPAdapter

from app.api_115 import Client115
from app.api_guangya import ClientGuangya, GuangyaAuthError

logger = logging.getLogger("play_proxy")

# 复用共享 HTTP 连接池（keep-alive，省去每次查 Emby/代拉/反代的 TCP+TLS 握手）；
# 同时检测 requests.* 是否被单测 patch，确保与既有单测 100% 兼容。
_ORIG_REQUESTS_GET = requests.get
_ORIG_REQUESTS_HEAD = requests.head
_ORIG_REQUESTS_POST = requests.post
_ORIG_REQUESTS_REQUEST = requests.request
_HTTP_SESSION_LOCK = threading.Lock()
_HTTP_SESSION = None


def _get_http_session() -> requests.Session:
    global _HTTP_SESSION
    if _HTTP_SESSION is not None:
        return _HTTP_SESSION
    with _HTTP_SESSION_LOCK:
        if _HTTP_SESSION is None:
            sess = requests.Session()
            adapter = HTTPAdapter(pool_connections=64, pool_maxsize=128)
            sess.mount("http://", adapter)
            sess.mount("https://", adapter)
            _HTTP_SESSION = sess
    return _HTTP_SESSION


def _http_get(url: str, **kwargs):
    kwargs.setdefault("timeout", 30)
    if requests.get is not _ORIG_REQUESTS_GET:
        return requests.get(url, **kwargs)
    return _get_http_session().get(url, **kwargs)


def _http_head(url: str, **kwargs):
    kwargs.setdefault("timeout", 30)
    if requests.head is not _ORIG_REQUESTS_HEAD:
        return requests.head(url, **kwargs)
    return _get_http_session().head(url, **kwargs)


def _http_post(url: str, **kwargs):
    kwargs.setdefault("timeout", 30)
    if requests.post is not _ORIG_REQUESTS_POST:
        return requests.post(url, **kwargs)
    return _get_http_session().post(url, **kwargs)


def _http_request(method: str, url: str, **kwargs):
    kwargs.setdefault("timeout", 30)
    if requests.request is not _ORIG_REQUESTS_REQUEST:
        return requests.request(method, url, **kwargs)
    return _get_http_session().request(method, url, **kwargs)


# PlaybackInfo 响应拦截异步预热开关（默认开启，可设 PLAY_PROXY_PREWARM_PLAYBACK_INFO=0 关闭）
_PREWARM_PLAYBACK_INFO_DEFAULT = (
    os.environ.get("PLAY_PROXY_PREWARM_PLAYBACK_INFO", "1").strip().lower()
    not in ("0", "false", "no", "off")
)
_PLAYBACK_INFO_MAX_BYTES = 2 * 1024 * 1024  # 超过 2MB 的异常响应不做嗅探，直接流式透传
_PLAYBACK_INFO_PREWARM_DEDUP_SECONDS = 30
# 播放下一集后台预热开关（默认开启，可设 PLAY_PROXY_PREWARM_NEXT_EPISODE=0 关闭）
_PREWARM_NEXT_EPISODE_DEFAULT = (
    os.environ.get("PLAY_PROXY_PREWARM_NEXT_EPISODE", "1").strip().lower()
    not in ("0", "false", "no", "off")
)
_PREWARM_TTL_SECONDS = 600
# 下一集预热防刷护栏：延迟触发（秒）与每账号每分钟最大预热次数
_PREWARM_DELAY_SECONDS = max(
    0.0, float(os.environ.get("PLAY_PROXY_PREWARM_DELAY_SECONDS", "15") or "15")
)
_PREWARM_MAX_PER_ACCOUNT_PER_MIN = max(
    1, int(os.environ.get("PLAY_PROXY_PREWARM_MAX_PER_MIN", "2") or "2")
)
# 115 单账号风控熔断退避阶梯（秒）：2 分钟 -> 5 分钟 -> 15 分钟
_RISK_COOLDOWN_LADDER = (120, 300, 900)
_RISK_SOFT_STRIKE_THRESHOLD = 2  # 软失败（如秒传超时）连续达到该次数触发账号级熔断
# 115 单账号 API 温和节流最小间隔（秒），降低高峰期并发触发 405 的概率
_P115_API_MIN_INTERVAL_SECONDS = max(
    0.0, float(os.environ.get("PLAY_PROXY_115_MIN_INTERVAL", "0.18") or "0.18")
)
# 异常客户端刷流风控告警阈值（5 分钟内请求不同影片数）
_CLIENT_BURST_WINDOW_SECONDS = 300
_CLIENT_BURST_WARN_ITEMS = max(
    3, int(os.environ.get("PLAY_PROXY_BURST_WARN_ITEMS", "15") or "15")
)
# 播放副本定时分批删除（降低单次大批量删文件触发 115 风控风险）
_CLEAN_BATCH_SIZE = max(
    1, int(os.environ.get("PLAY_PROXY_CLEAN_BATCH_SIZE", "50") or "50")
)
_CLEAN_BATCH_SLEEP_SECONDS = max(
    0.0, float(os.environ.get("PLAY_PROXY_CLEAN_BATCH_SLEEP", "2.0") or "2.0")
)
# 定时自动清理保护窗（秒）：跳过近 15 分钟内刚秒传落盘的活跃副本；手动清理不受此限
_CLEAN_RECENT_PROTECT_SECONDS = 15 * 60


def _pickcode_to_file_id(pickcode: str) -> str:
    """本地 0ms 将 115 pickcode 解码为 file_id（不调用网络 API）。"""
    pc = str(pickcode or "").strip()
    if not pc:
        return ""
    try:
        from p115pickcode import pickcode_to_id
        fid = pickcode_to_id(pc)
        return str(fid) if fid and int(fid) > 0 else ""
    except Exception:
        return ""


def _parse_item_mtime_epoch(raw_ts) -> float:
    """解析 115 文件时间字段（支持 int/str Unix 时间戳或 YYYY-MM-DD HH:MM[:SS]），无法解析返回 0.0。"""
    if raw_ts is None or raw_ts == "":
        return 0.0
    if isinstance(raw_ts, (int, float)):
        return float(raw_ts) if raw_ts > 0 else 0.0
    s = str(raw_ts).strip()
    if not s:
        return 0.0
    if s.isdigit():
        val = float(s)
        return val if val > 0 else 0.0
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return time.mktime(time.strptime(s, fmt))
        except ValueError:
            continue
    return 0.0
# 流式转发块大小（256KB：降低 4K 高码率场景 syscall 与 Python 循环开销）
_STREAM_CHUNK_SIZE = 256 * 1024


def _looks_like_115_risk_error(err) -> bool:
    """判断异常或返回消息是否像 115 405 / 频控 / 风控信号。"""
    text = str(err or "").lower()
    if not text:
        return False
    return (
        "405" in text
        or "method not allowed" in text
        or "风控" in text
        or "限流" in text
        or "频繁" in text
        or "too many" in text
        or "429" in text
    )

_BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_CONFIG_DIR_ENV = os.environ.get("TG_CONFIG_DIR") or os.environ.get("CONFIG_DIR")
CONFIG_DIR = os.path.abspath(_CONFIG_DIR_ENV) if _CONFIG_DIR_ENV else os.path.join(_BASE_DIR, "config")
CONFIG_FILE = os.path.join(CONFIG_DIR, "config.json")
PLAY_COPIES_FILE = os.path.join(CONFIG_DIR, "play_copies.json")
PLAY_PROXY_LOG_FILE = os.path.join(CONFIG_DIR, "logs", "play_proxy.log")
# 播放访问记录（谁/哪个入口/放了什么），落盘环形缓冲
PLAY_ACCESS_FILE = os.path.join(CONFIG_DIR, "play_proxy_access.json")
_PLAY_ACCESS_MAX = 300
# 同一 入口+用户+item 在该时间窗内合并为一条（更新时间与次数）；
# 30 分钟窗口可覆盖 SenPlayer/Infuse 等播放器播片期间每 7~10 分钟续连请求，避免同一集拆成多条
_PLAY_ACCESS_DEDUP_SECONDS = 1800

# 活跃播放登记（用于账号并发阈值路由）：条目 TTL（秒），防止 Emby 会话无法反查时脏数据累积
_ACTIVE_PLAY_TTL = 4 * 3600
# 活跃登记落盘节流间隔（秒）：1s 内多次登记只落盘一次，且放后台线程，避免拖慢 302 起播
_ACTIVE_PLAYS_SAVE_INTERVAL = 1.0
# 跨号秒传失败冷却（秒）：同一 播放账号+资源路径 秒传失败后，该时间窗内跳过重试、直接回退主号出链，
# 避免播放器起播的多次 range 请求反复刷 115 秒传 API（列目录/秒传校验）而拖慢起播
_TRANSFER_FAIL_COOLDOWN_SECONDS = 30
# 跨号秒传总超时（秒）：秒传环节（含 115 反作弊 sign_check 二次校验的 Range 读源文件）整体耗时上限。
# 超过该值仍未返回（115 限流/风控导致的"拖慢不报错"）即放弃小号秒传、直接用主号直链兜底起播，
# 后台线程继续把秒传跑完（副本落盘供下次复用）。可被环境变量覆盖。
_SECOND_TRANSFER_TIMEOUT_SECONDS = max(
    3, int(os.environ.get("SECOND_TRANSFER_TIMEOUT_SECONDS", "8") or "8")
)
# Emby /Sessions 拉取缓存（秒）
_EMBY_SESSIONS_TTL = 10
# 活跃播放登记落盘文件（重启后恢复，重启前开始的播放仍可被会话匹配续上）
ACTIVE_PLAYS_FILE = os.path.join(CONFIG_DIR, "play_proxy_active.json")

# 115 目录路径 -> cid 映射的持久化文件：容器重启后冷启动无需逐级列目录（冷起播最大头，实测 3.7s）
PLAY_DIR_CID_FILE = os.path.join(CONFIG_DIR, "play_dir_cid_cache.json")
# 持久化条目的 wall-clock 有效期（秒）：媒体库目录结构相对稳定，给 24h；
# 陈旧 cid（目录被删/重建）由 locate 路径的失效重试兜底
_DIR_CID_PERSIST_TTL = 24 * 3600

# 异地公网 IP 与播放小号的粘性时长（秒）：同 IP 连续追剧优先粘在同一小号，避免多号串 IP
_IP_STICKY_TTL = 6 * 3600

# IP 归属地/运营商查询（ip-api.com 免费批量接口），结果缓存 24h
_IP_GEO_TTL = 24 * 3600
_IP_GEO_FAIL_TTL = 60
_IP_GEO_MAX_ITEMS = 2048
_ip_geo_cache: dict = {}  # ip -> (expire_ts, {"region": str, "isp": str})
_ip_geo_lock = threading.Lock()
_ip_geo_inflight: set = set()  # 后台异步预热去重集合，避免重复并发查同一 IP


def _normalize_client_ip(ip: str) -> str:
    """规范化客户端 IP 字符串（兼容 ::ffff:a.b.c.d 映射地址）。"""
    raw = str(ip or "").strip()
    if not raw:
        return ""
    try:
        import ipaddress
        addr = ipaddress.ip_address(raw)
        if getattr(addr, "ipv4_mapped", None) is not None:
            addr = addr.ipv4_mapped
        return str(addr)
    except Exception:
        return raw


def _is_private_ip(ip: str) -> bool:
    norm = _normalize_client_ip(ip)
    if not norm:
        return False
    try:
        import ipaddress
        addr = ipaddress.ip_address(norm)
        return bool(addr.is_private or addr.is_loopback or addr.is_link_local)
    except Exception:
        return False


_BUILTIN_LOCAL_NETWORKS = None


def _get_builtin_local_networks():
    global _BUILTIN_LOCAL_NETWORKS
    if _BUILTIN_LOCAL_NETWORKS is None:
        import ipaddress
        _BUILTIN_LOCAL_NETWORKS = tuple(
            ipaddress.ip_network(cidr)
            for cidr in (
                "10.0.0.0/8",
                "172.16.0.0/12",
                "192.168.0.0/16",
                "127.0.0.0/8",
                "169.254.0.0/16",
                "::1/128",
                "fc00::/7",
                "fe80::/10",
            )
        )
    return _BUILTIN_LOCAL_NETWORKS


def _is_local_or_whitelisted_ip(ip: str, extra_cidrs: str = "") -> bool:
    """判断客户端 IP 是否属于本地/内网或配置的白名单网段。

    空 IP（如管理页试解析、内部调用）视为本地，不触发异地拦截。
    内置放行 RFC1918 内网、回环与链路本地地址；Tailscale(100.64.0.0/10) 等可通过 extra_cidrs 放行。
    """
    norm = _normalize_client_ip(ip)
    if not norm:
        return True
    try:
        import ipaddress
        addr = ipaddress.ip_address(norm)
        for net in _get_builtin_local_networks():
            if addr.version == net.version and addr in net:
                return True
        for raw_token in re.split(r"[,，;\s]+", str(extra_cidrs or "")):
            token = raw_token.strip()
            if not token:
                continue
            try:
                net = ipaddress.ip_network(token, strict=False)
                if addr.version == net.version and addr in net:
                    return True
            except Exception:
                continue
        return False
    except Exception:
        return True


_ISP_CN_RULES = (
    (("china mobile", "cmcc", "cmnet", "中国移动", "移动"), "中国移动"),
    (("china unicom", "china169", "cncgroup", "unicom", "中国联通", "联通"), "中国联通"),
    (("chinanet", "china telecom", "chinatelecom", "ctnet", "cn2", "中国电信", "电信"), "中国电信"),
    (("china broadcast", "cbn", "gdcatv", "topway", "中国广电", "广电"), "中国广电"),
    (("cernet", "china education", "教育网"), "教育网"),
    (("cstnet", "科技网"), "科技网"),
    (("china tietong", "railcom", "铁通"), "中国铁通"),
    (("great wall", "dr.peng", "pengboshi", "长城宽带", "鹏博士"), "长城宽带"),
    (("alibaba", "aliyun", "阿里云"), "阿里云"),
    (("tencent", "腾讯云"), "腾讯云"),
    (("huawei", "华为云"), "华为云"),
    (("cloudflare",), "Cloudflare"),
    (("amazon", "aws"), "AWS"),
    (("google",), "Google"),
    (("microsoft", "azure"), "微软云"),
    (("netcup",), "Netcup"),
)


def _normalize_isp_cn(isp: str) -> str:
    """将 ip-api / 兜底接口返回的冗长英文或简写运营商名统一映射为简明中文。"""
    raw = str(isp or "").strip()
    if not raw:
        return ""
    low = raw.lower()
    for keywords, cn in _ISP_CN_RULES:
        if any(k in low for k in keywords):
            return cn
    return raw


_GEO_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36"
}


def _resolve_ip_geo_baidu(ip: str) -> dict:
    """第一主源（国内直连高精度）：百度 opendata，返回如「江苏省无锡市 移动」「上海市浦东新区 电信」。"""
    try:
        r = requests.get(
            "https://opendata.baidu.com/api.php",
            params={"query": ip, "co": "", "resource_id": "6006", "oe": "utf8"},
            headers=_GEO_HEADERS,
            timeout=3.5,
        )
        if r.status_code == 200:
            data = (r.json() or {}).get("data") or []
            loc = str((data[0] or {}).get("location") or "").strip() if data else ""
            if loc:
                parts = loc.split()
                if len(parts) >= 2:
                    region = " ".join(parts[:-1])
                    isp = _normalize_isp_cn(parts[-1])
                    return {"region": region, "isp": isp}
                return {"region": loc, "isp": ""}
    except Exception:
        pass
    return {}


def _resolve_ip_geo_ip9(ip: str) -> dict:
    """第二备源（国内高精度）：ip9.com.cn，返回省市区与中文运营商。"""
    try:
        r = requests.get(
            "https://ip9.com.cn/get",
            params={"ip": ip},
            headers=_GEO_HEADERS,
            timeout=3.5,
        )
        if r.status_code == 200:
            body = r.json() or {}
            if body.get("ret") == 200:
                dt = body.get("data") or {}
                parts = [str(dt.get(k) or "").strip() for k in ("prov", "city", "area")]
                parts = [x for x in parts if x]
                dedup = list(dict.fromkeys(parts))
                region = " ".join(dedup)
                isp = _normalize_isp_cn(dt.get("isp") or "")
                if region or isp:
                    return {"region": region, "isp": isp}
    except Exception:
        pass
    return {}


def _resolve_ip_geo_single_cn(ip: str) -> tuple:
    geo = _resolve_ip_geo_baidu(ip)
    if not geo:
        geo = _resolve_ip_geo_ip9(ip)
    return ip, geo


def resolve_ip_geo(ips) -> dict:
    """批量查询 IP 归属地与运营商（国内优先三级查询）。

    优先级：百度 opendata（国内直连高精度）→ ip9.com.cn（国内备源）→ ip-api.com（海外兜底）。
    返回 {ip: {"region": "江苏省无锡市", "isp": "中国移动"}}；局域网返回「局域网」。
    成功结果缓存 24h，失败结果仅缓存 60s 避免长时间空白。
    """
    result = {}
    if not ips:
        return result
    now = time.time()
    pending = []
    with _ip_geo_lock:
        for ip in dict.fromkeys(str(i).strip() for i in ips if i):
            if _is_private_ip(ip):
                result[ip] = {"region": "局域网", "isp": ""}
                continue
            hit = _ip_geo_cache.get(ip)
            if hit and hit[0] > now:
                result[ip] = hit[1]
            else:
                pending.append(ip)
    if not pending:
        return result
    resolved = {}
    # 1) 百度主查 + ip9 备查（并发线程池，单批最多查 30 个不同 IP 避免阻塞页面）
    cn_batch = pending[:30]
    try:
        from concurrent.futures import ThreadPoolExecutor
        workers = min(6, max(1, len(cn_batch)))
        with ThreadPoolExecutor(max_workers=workers) as pool:
            for ip, geo in pool.map(_resolve_ip_geo_single_cn, cn_batch):
                if geo:
                    resolved[ip] = geo
    except Exception as exc:
        logger.debug("[PlayProxy] 国内 IP 归属地并发查询异常: %s", exc)
    # 2) 未命中的 IP（如海外 IP 或国内源偶发超时）走 ip-api.com 批量兜底
    still_missing = [ip for ip in pending[:100] if ip not in resolved]
    if still_missing:
        try:
            resp = requests.post(
                "http://ip-api.com/batch?lang=zh-CN&fields=status,query,regionName,city,isp",
                json=still_missing, timeout=4,
            )
            if resp.status_code == 200:
                for item in resp.json() or []:
                    if item.get("status") != "success":
                        continue
                    parts = [p for p in (item.get("regionName"), item.get("city")) if p]
                    dedup = list(dict.fromkeys(parts))
                    geo = {"region": " ".join(dedup), "isp": _normalize_isp_cn(item.get("isp") or "")}
                    resolved[item.get("query") or ""] = geo
        except Exception as exc:
            logger.debug("[PlayProxy] ip-api 兜底查询失败: %s", exc)
    with _ip_geo_lock:
        expired_ips = [k for k, (exp, _) in _ip_geo_cache.items() if exp <= now]
        for k in expired_ips:
            _ip_geo_cache.pop(k, None)
        for ip in pending:
            hit_geo = resolved.get(ip)
            geo = hit_geo or {"region": "", "isp": ""}
            ttl = _IP_GEO_TTL if hit_geo else _IP_GEO_FAIL_TTL
            _ip_geo_cache.pop(ip, None)
            _ip_geo_cache[ip] = (now + ttl, geo)
            result[ip] = geo
        while len(_ip_geo_cache) > _IP_GEO_MAX_ITEMS:
            _ip_geo_cache.pop(next(iter(_ip_geo_cache)))
    return result


_MUNICIPALITIES = ("北京", "上海", "天津", "重庆", "香港", "澳门")
_AUTONOMOUS_REGION_RE = re.compile(r"(?:壮族|回族|维吾尔)?自治区")


def _normalize_city_key(region: str) -> str:
    """将 IP 归属地文本归一为城市级键（用于同城亲和分流）。

    示例：
    - 上海市浦东新区 / 上海市徐汇区 / 上海 上海 -> 上海
    - 江苏省无锡市 / 江苏省无锡市江阴市 / 江苏 无锡 -> 江苏无锡
    - 广西壮族自治区南宁市 -> 广西南宁
    - 局域网 / 空字符串 -> ""
    """
    s = str(region or "").strip()
    if not s or s == "局域网":
        return ""
    compact = re.sub(r"\s+", "", s)
    if compact.startswith("中国") and len(compact) > 2:
        compact = compact[2:]
    for m in _MUNICIPALITIES:
        if compact.startswith(m):
            return m
    s_clean = _AUTONOMOUS_REGION_RE.sub("省", compact)
    m = re.match(r"^([\u4e00-\u9fff]{2,3}?)省([\u4e00-\u9fff]{2,8}?)(?:市|地区|自治州|盟)", s_clean)
    if m:
        return f"{m.group(1)}{m.group(2)}"
    parts = [p.strip() for p in re.split(r"\s+", s) if p.strip()]
    if len(parts) >= 2 and all(re.search(r"[\u4e00-\u9fff]", p) for p in parts[:2]):
        p0 = _AUTONOMOUS_REGION_RE.sub("", parts[0]).rstrip("省市")
        p1 = re.sub(r"(?:市|地区|自治州|盟)$", "", parts[1])
        if p0 in _MUNICIPALITIES:
            return p0
        if p0 and p1:
            return p0 if p0 == p1 else f"{p0}{p1}"
    if re.fullmatch(r"[\u4e00-\u9fff]{2,12}", compact):
        return re.sub(r"(?:省|市|特别行政区)$", "", compact)
    return s


def get_cached_ip_city(ip: str, warmup: bool = True) -> str:
    """非阻塞读取 IP 的缓存归属城市键（0ms 不拖慢 302 起播）。

    未命中缓存时立即返回空串，并在 warmup=True 时后台异步触发 resolve_ip_geo 预热。
    """
    norm_ip = _normalize_client_ip(ip)
    if not norm_ip or _is_local_or_whitelisted_ip(norm_ip):
        return ""
    now = time.time()
    need_warmup = False
    with _ip_geo_lock:
        hit = _ip_geo_cache.get(norm_ip)
        if hit and hit[0] > now:
            return _normalize_city_key((hit[1] or {}).get("region") or "")
        if warmup and norm_ip not in _ip_geo_inflight:
            _ip_geo_inflight.add(norm_ip)
            need_warmup = True
    if need_warmup:
        def _bg_warmup(target_ip: str):
            try:
                resolve_ip_geo([target_ip])
            except Exception:
                pass
            finally:
                with _ip_geo_lock:
                    _ip_geo_inflight.discard(target_ip)
        threading.Thread(target=_bg_warmup, args=(norm_ip,), daemon=True, name=f"ip-geo-{norm_ip}").start()
    return ""


def _parse_allowed_regions(raw: str) -> tuple:
    """解析账号级允许外网地区白名单（逗号/分号/顿号分隔），归一化为小写关键词元组。"""
    tokens = []
    for part in re.split(r"[,，;；、\n]+", str(raw or "")):
        s = part.strip()
        if not s:
            continue
        norm = (_normalize_city_key(s) or s).strip().lower()
        if norm and norm not in tokens:
            tokens.append(norm)
    return tuple(tokens)


def _region_matches_allowed(raw_region: str, allowed_tokens: tuple) -> bool:
    """判定 IP 归属地文本是否命中账号允许地区白名单（Fail-Closed：空归属地返回 False）。"""
    if not allowed_tokens:
        return True
    raw = str(raw_region or "").strip()
    if not raw:
        return False
    city_key = _normalize_city_key(raw).lower()
    compact = re.sub(r"\s+", "", raw).lower()
    return any((tok in city_key) or (tok in compact) for tok in allowed_tokens)


def get_ip_region_sync(ip: str) -> str:
    """读取 IP 原始归属地文本：优先命中 24h 内存缓存（0ms），仅在未命中时同步快查一次并写入缓存。"""
    norm_ip = _normalize_client_ip(ip)
    if not norm_ip or _is_local_or_whitelisted_ip(norm_ip):
        return ""
    now = time.time()
    with _ip_geo_lock:
        hit = _ip_geo_cache.get(norm_ip)
        if hit and hit[0] > now:
            return str((hit[1] or {}).get("region") or "")
    try:
        geo = (resolve_ip_geo([norm_ip]) or {}).get(norm_ip) or {}
        return str(geo.get("region") or "")
    except Exception:
        return ""


# strm 指向云端真实视频时的候选扩展名
_VIDEO_EXTS = (".mkv", ".mp4", ".ts", ".avi", ".mov", ".wmv", ".flv", ".iso", ".m2ts", ".rmvb", ".webm", ".mpg", ".vob")

# 剧集集号（跨盘模糊匹配用）：S01E02 / s1e12 / S01E1155（长篇动漫4位集号）
_EP_RE = re.compile(r"[Ss](\d{1,2})[Ee](\d{1,4})")

# 质量/版本标签（跨盘文件名差异主要来自这些尾巴，如 光鸭 xxx.DV.mkv vs 115 xxx.mkv）
_QUALITY_TOKEN_RE = re.compile(
    r"(?i)(?<![a-z0-9])(?:1080p|2160p|720p|480p|576p|4k|8k|hdr10\+?|hdr|dolby|vision|"
    r"dv|web[-. ]?dl|webrip|bluray|bdrip|hdtv|remux|x264|x265|h264|h265|hevc|avc|av1|"
    r"aac|ac3|eac3|dts|flac|truehd|atmos|10bit|8bit|60fps)(?![a-z0-9])"
)


def _normalize_video_stem(stem: str) -> str:
    """归一化视频文件名主干：去质量标签/「第N集」/分隔符/emoji标记，用于跨盘模糊匹配。

    两盘文件常带各自盘的 emoji 标记（光鸭 xxx.🦆.mp4 vs 115 xxx.☁️.mkv），
    非文字符号一律剥除，只留中日韩文字与字母数字。"""
    s = str(stem or "").lower()
    s = _QUALITY_TOKEN_RE.sub("", s)
    s = re.sub(r"第\s*\d+\s*集", "", s)
    # 剥 emoji/符号：保留 CJK 统一表意、日文假名、韩文音节、\w（字母数字下划线）
    s = re.sub(r"[^\w\u4e00-\u9fff\u3040-\u30ff\uac00-\ud7af]+", "", s)
    return s

# 服务端代拉 302 时请求上游使用的兜底 UA（与 Redia 一致；光鸭/AList 直链不绑定 UA）
_DEFAULT_UA = "Emby/2.1.09g (Linux;Android 11) ExoPlayerLib/2.18.7"


def _resolve_log_level() -> int:
    """读取 playback_proxy.log_level（默认 INFO），非法值回退 INFO。"""
    try:
        cfg = load_playback_config()
        level_name = str(cfg.get("log_level") or "INFO").strip().upper()
    except Exception:
        level_name = "INFO"
    return getattr(logging, level_name, logging.INFO)


def _ensure_log_handler():
    """给 play_proxy logger 挂独立滚动日志文件（幂等）。"""
    if getattr(logger, "_pp_file_handler", None):
        return
    try:
        os.makedirs(os.path.dirname(PLAY_PROXY_LOG_FILE), exist_ok=True)
        from logging.handlers import RotatingFileHandler
        handler = RotatingFileHandler(
            PLAY_PROXY_LOG_FILE, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8",
        )
        handler.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
        logger.addHandler(handler)
        logger._pp_file_handler = handler
    except Exception:
        pass


def apply_log_level():
    """按配置设置 logger/handler 级别（幂等，reload 时可重复调用）。"""
    _ensure_log_handler()
    level = _resolve_log_level()
    logger.setLevel(level)
    handler = getattr(logger, "_pp_file_handler", None)
    if handler is not None:
        handler.setLevel(level)


def clear_logs() -> None:
    """安全清空播放代理日志及其历史滚动备份（持 RotatingFileHandler 锁并重开流）。"""
    handler = getattr(logger, "_pp_file_handler", None)
    os.makedirs(os.path.dirname(PLAY_PROXY_LOG_FILE), exist_ok=True)
    if handler is not None:
        handler.acquire()
    try:
        if handler is not None:
            try:
                handler.flush()
            except Exception:
                pass
            if getattr(handler, "stream", None) is not None:
                try:
                    handler.stream.close()
                except Exception:
                    pass
                handler.stream = None
        with open(PLAY_PROXY_LOG_FILE, "w", encoding="utf-8") as f:
            f.write("")
        backup_count = int(getattr(handler, "backupCount", 3) or 3)
        for idx in range(1, max(3, backup_count) + 1):
            backup_path = f"{PLAY_PROXY_LOG_FILE}.{idx}"
            if os.path.exists(backup_path):
                try:
                    os.remove(backup_path)
                except OSError:
                    pass
    finally:
        if handler is not None:
            handler.release()


apply_log_level()

DEFAULT_PLAYBACK_PROXY_CONFIG = {
    "enabled": False,
    "url_cache_expire": 1800,
    "accounts_115": [],
    "accounts_123": [],
    "accounts_guangya": [],
    "emby_servers": [],
    # 光鸭限速应急开关：命中光鸭账号出链前，先用该 115 账号按同相对路径
    # （集号/归一化文件名模糊匹配）劫持到 115 直链；空字符串 = 关闭。
    "guangya_fallback_115_account": "",
    # 光鸭限速探测：出链后先下载首段实测速度，低于阈值视为限速，
    # 按映射顺序切换到下一个光鸭账号（大号限速 → 小号镜像接管）。
    "guangya_speed_probe_enabled": False,
    "guangya_speed_probe_bytes": 524288,     # 探测下载字节数（512KB）
    "guangya_speed_probe_min_kbps": 1024,    # 最低速度阈值 KB/s（约 1MB/s）
    "guangya_speed_probe_timeout": 15,       # 探测总超时（秒）
    "guangya_slow_cache_seconds": 300,       # 限速账号判定缓存（期间直接跳过该账号）
    # 115 异地 302 防风控策略（方案 C）：
    # - remote_block_primary_fallback: 公网异地 IP 在配置了播放小号时，小号满载/熔断/秒传失败禁止回退主号 302
    # - remote_max_ips_per_account: 单 115 小号同时服务的不同异地公网 IP 上限（0 = 不限）
    # - remote_local_cidrs: 额外视为本地白名单的 IP/CIDR（逗号分隔，如 Tailscale 网段或自家固定公网 IP）
    "remote_block_primary_fallback": True,
    "remote_max_ips_per_account": 0,
    "remote_local_cidrs": "",
    "remote_city_affinity": False,
    # 禁止连接的播放器客户端关键词（逗号分隔，不区分大小写，如 "Hills, Infuse"）；空字符串 = 不限制
    "blocked_clients": "",
    # 302 起播预热开关（WebUI 可切换；未保存过时按环境变量默认值）
    "prewarm_playback_info": _PREWARM_PLAYBACK_INFO_DEFAULT,
    "prewarm_next_episode": _PREWARM_NEXT_EPISODE_DEFAULT,
    # 跨源故障自动切换：起播阶段主源解析失败时，自动尝试同一影片其他 MediaSources
    "cross_source_failover": False,
    # 日志级别：DEBUG/INFO/WARNING/ERROR，默认 INFO（DEBUG 太多会刷屏）
    "log_level": "INFO",
}

# 拦截的播放路径：/emby/videos/{id}/stream*、/videos/{id}/original、/emby/Audio/{id}/universal 等
_PLAY_PATH_RE = re.compile(
    r"^/(?:emby/)?(?:videos|Audio)/(?P<item>[0-9a-fA-F-]+)/(?P<kind>stream|original|universal)(?:\.[^/?]+)?/?$"
)
# 拦截预热的 PlaybackInfo 路径：/(emby/)?Items/{id}/PlaybackInfo
_PLAYBACK_INFO_PATH_RE = re.compile(
    r"^/(?:emby/)?Items/(?P<item>[0-9a-fA-F-]+)/PlaybackInfo/?$",
    re.IGNORECASE,
)

_HOP_BY_HOP_HEADERS = {
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade", "host",
    "accept-encoding",
}


def _atomic_write_json(path: str, data, *, indent=None) -> None:
    """进程/线程安全的原子 JSON 落盘（唯一临时文件 + os.replace）。"""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp_path = f"{path}.tmp.{os.getpid()}.{threading.get_ident()}.{time.time_ns()}"
    try:
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=indent)
        os.replace(tmp_path, path)
    finally:
        try:
            if os.path.exists(tmp_path):
                os.remove(tmp_path)
        except OSError:
            pass


def load_playback_config() -> dict:
    """读取 config.json 中的 playback_proxy 块（带默认值补全）。"""
    env_dir = (os.environ.get("TG_CONFIG_DIR") or os.environ.get("CONFIG_DIR") or "").strip()
    cfg_file = os.path.join(env_dir, "config.json") if env_dir else CONFIG_FILE
    cfg = dict(DEFAULT_PLAYBACK_PROXY_CONFIG)
    try:
        with open(cfg_file, "r", encoding="utf-8") as f:
            raw = json.load(f)
        block = raw.get("playback_proxy")
        if isinstance(block, dict):
            cfg.update(block)
    except FileNotFoundError:
        pass
    except Exception as exc:
        logger.warning("[PlayProxy] 读取配置失败: %s", exc)
    cfg["accounts_115"] = [a for a in (cfg.get("accounts_115") or []) if isinstance(a, dict)]
    cfg["accounts_123"] = [a for a in (cfg.get("accounts_123") or []) if isinstance(a, dict)]
    cfg["accounts_guangya"] = [a for a in (cfg.get("accounts_guangya") or []) if isinstance(a, dict)]
    cfg["emby_servers"] = [s for s in (cfg.get("emby_servers") or []) if isinstance(s, dict)]
    return cfg


def _split_accounts(text: str) -> list:
    """按逗号（含中文逗号）拆分账号名，去空白/首尾斜杠、去空项。"""
    result = []
    for part in re.split(r"[,，]", str(text or "")):
        part = part.strip().strip("/")
        if part:
            result.append(part)
    return result


def _as_list(value) -> list:
    """归一化为账号名列表：None → []，str → [str]，list/tuple 原样返回。"""
    if value is None:
        return []
    if isinstance(value, str):
        return [value] if value else []
    return list(value)


def _split_priority_chain(text: str):
    """解析优先级链 `小号@5 > 大号@5 > 主号` → (["小号","大号","主号"], [5,5,None])。

    每个账号可带 @N 并发阈值；末位不带 @N 视为不限（None）。
    """
    names = []
    thresholds = []
    for part in re.split(r">", str(text or "")):
        part = part.strip().strip("/")
        if not part:
            continue
        name, thr = part, None
        if "@" in part:
            name, _, t = part.partition("@")
            name = name.strip().strip("/")
            t = t.strip()
            if t.isdigit():
                thr = int(t)
        if name:
            names.append(name)
            thresholds.append(thr)
    return names, thresholds


@lru_cache(maxsize=64)
def _extract_host_netloc(host: str) -> str:
    return urlsplit(host).netloc


@lru_cache(maxsize=128)
def _parse_filepath_mapping_cached(text: str) -> tuple:
    rules = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=>" not in line:
            continue
        left, right = line.split("=>", 1)
        prefix = left.strip().replace("\\", "/")
        target = right.strip()
        if not prefix or not target:
            continue
        if not prefix.endswith("/"):
            prefix += "/"
        relay = False
        if target.lower().startswith("proxy "):
            relay = True
            target = target[6:].strip()
        if target.lower().startswith("http://") or target.lower().startswith("https://"):
            rules.append((prefix, None, None, (), target.rstrip("/") + "/", relay))
            continue
        if ">>" in target:
            src_raw, dst_raw = target.split(">>", 1)
            src = src_raw.strip().strip("/")
            rules.append((prefix, (src,) if src else (), tuple(_split_accounts(dst_raw)), (), None, False))
        elif ">" in target:
            names, thresholds = _split_priority_chain(target)
            rules.append((prefix, tuple(names), (), tuple(thresholds), None, False))
        else:
            rules.append((prefix, tuple(_split_accounts(target)), (), (), None, False))
    # 前缀最长优先
    rules.sort(key=lambda r: len(r[0]), reverse=True)
    return tuple(rules)


def parse_filepath_mapping(text: str) -> list:
    """解析映射文本，返回 [(prefix, source_names, play_names, thresholds, http_base, relay)]。

    source_names / play_names 为账号名列表；thresholds 为优先级链的并发阈值列表
    （与 source_names 平行，非优先级模式为空列表）；http 映射两账号字段为 None。

    行格式：
      /CloudNAS/115open/ => 主号                  # 直接用「主号」出直链
      /CloudNAS/115open/ => 主号,备号            # 随机选择：逗号分隔，随机挑一个账号出链，缺文件秒传兜底
      /CloudNAS/115open/ => 小号@5 > 大号@5 > 主号  # 优先级链：优先小号，小号并发>=5 走大号，大号满走主号兜底
      /CloudNAS/115open/ => 主号 >> 小号          # 主号定位资源，秒传到小号播放
      /CloudNAS/115open/ => 主号 >> 小号1,小号2   # 多目标小号：随机打乱依次秒传，成功即用
      /CloudNAS/光鸭云盘/ => 光鸭                                    # 光鸭原生 API 直出（accounts_guangya）
      /CloudNAS/光鸭云盘/ => http://192.168.1.10:5244/d/光鸭云盘/     # 服务端代拉 302（AList 等 HTTP 源）
      /CloudNAS/光鸭云盘/ => proxy http://192.168.1.10:5244/d/光鸭云盘/  # 服务端代拉流转发
    """
    return [
        (
            prefix,
            list(src) if src is not None else None,
            list(play) if play is not None else None,
            list(thresh),
            http_base,
            relay,
        )
        for prefix, src, play, thresh, http_base, relay in _parse_filepath_mapping_cached(str(text or ""))
    ]


# Cloud account clients (115/123/Guangya), caches, copy registry, Emby client, and access log.
# (extracted to app/services/play_proxy_accounts.py; re-exported here for compatibility).
from app.services.play_proxy_accounts import (
    _TTLCache,
    _DirCidStore,
    PlayAccount115,
    PlayAccount123,
    PlayAccountGuangya,
    PlayCopyRegistry,
    EmbyClient,
    PlayAccessLog,
)



def _extract_emby_token(full_path: str, headers) -> str:
    """从请求里取 Emby 用户令牌（query api_key / X-Emby-Token / X-Emby-Authorization）。"""
    try:
        query = parse_qs(urlsplit(full_path).query)
        for key in ("api_key", "ApiKey", "apikey"):
            if query.get(key):
                return query[key][0]
        if hasattr(headers, "get"):
            tok = headers.get("X-Emby-Token") or headers.get("X-MediaBrowser-Token") or ""
            if tok:
                return tok
            # SenPlayer 等客户端走 X-Emby-Authorization: MediaBrowser Client=..., Token="xxx"
            auth = headers.get("X-Emby-Authorization") or headers.get("Authorization") or ""
            m = re.search(r'Token="?([0-9a-fA-F]{16,})"?', auth)
            if m:
                return m.group(1)
    except Exception:
        pass
    return ""


def _parse_blocked_clients(raw: str) -> tuple:
    """解析禁止客户端列表（支持中英文逗号、分号、换行分隔，去重保序并转小写）。"""
    items = []
    seen = set()
    for part in re.split(r"[,，;；\r\n]+", str(raw or "")):
        tok = part.strip().lower()
        if tok and tok not in seen:
            seen.add(tok)
            items.append(tok)
    return tuple(items)


@lru_cache(maxsize=64)
def _compile_blocked_clients(raw: str) -> tuple:
    compiled = []
    for tok in _parse_blocked_clients(raw):
        prefix = r"(?<![a-z0-9])" if re.match(r"^[a-z0-9]", tok) else ""
        suffix = r"(?![a-z0-9])" if re.search(r"[a-z0-9]$", tok) else ""
        compiled.append((tok, re.compile(prefix + re.escape(tok) + suffix, re.IGNORECASE)))
    return tuple(compiled)


def _extract_emby_client_hints(full_path: str, headers) -> list:
    """提取用于识别播放器客户端的字段（User-Agent / X-Emby-Client / Authorization Client=）。"""
    hints = []
    try:
        if headers:
            if hasattr(headers, "get"):
                ua = headers.get("User-Agent") or headers.get("user-agent") or ""
                client_hdr = headers.get("X-Emby-Client") or headers.get("x-emby-client") or ""
                auth = (
                    headers.get("X-Emby-Authorization")
                    or headers.get("x-emby-authorization")
                    or headers.get("Authorization")
                    or headers.get("authorization")
                    or ""
                )
            else:
                hmap = {str(k).lower(): str(v) for k, v in dict(headers).items()}
                ua = hmap.get("user-agent", "")
                client_hdr = hmap.get("x-emby-client", "")
                auth = hmap.get("x-emby-authorization") or hmap.get("authorization") or ""
            if ua:
                hints.append(str(ua))
            if client_hdr:
                hints.append(str(client_hdr))
            if auth:
                m = re.search(r'Client\s*=\s*(?:"([^"]*)"|([^,\s]+))', str(auth), re.IGNORECASE)
                if m:
                    val = (m.group(1) or m.group(2) or "").strip()
                    if val:
                        hints.append(val)
    except Exception:
        pass
    try:
        query = parse_qs(urlsplit(full_path).query)
        for k, vals in query.items():
            if k.lower() == "x-emby-client" and vals:
                hints.extend(str(v) for v in vals if v)
    except Exception:
        pass
    return hints


def _match_blocked_client(raw_blocked: str, full_path: str, headers) -> str:
    """若请求客户端命中 blocked_clients 黑名单，返回命中的规则词；否则返回空字符串。"""
    if not raw_blocked:
        return ""
    patterns = _compile_blocked_clients(str(raw_blocked))
    if not patterns:
        return ""
    hints = _extract_emby_client_hints(full_path, headers)
    if not hints:
        return ""
    for tok, pat in patterns:
        for h in hints:
            if pat.search(h):
                return tok
    return ""


def _extract_emby_device_id(full_path: str, headers) -> str:
    """从请求里取 Emby 设备 ID（query deviceId / X-Emby-DeviceId / Authorization 头）。"""
    try:
        query = parse_qs(urlsplit(full_path).query)
        for key in ("deviceId", "DeviceId", "deviceid"):
            if query.get(key):
                return query[key][0]
        if hasattr(headers, "get"):
            did = headers.get("X-Emby-DeviceId") or ""
            if did:
                return did
            auth = headers.get("X-Emby-Authorization") or ""
            m = re.search(r'DeviceId="?([^",]+)"?', auth)
            if m:
                return m.group(1)
    except Exception:
        pass
    return ""


# 用户令牌 → 用户名 缓存（"" 表示解析失败的负缓存）
_pp_user_cache = _TTLCache()
_pp_user_cache_lock = threading.Lock()
# item_id → 片名 缓存
_pp_item_name_cache = _TTLCache()


def _resolve_emby_user_name(host: str, user_token: str) -> str:
    """用用户自己的令牌问 Emby「我是谁」（GET /emby/Users/Me），带缓存。"""
    if not host or not user_token:
        return ""
    key = f"u:{host}|{user_token}"
    with _pp_user_cache_lock:
        cached = _pp_user_cache.get(key)
    if cached is not None:
        return "" if cached == "\x00" else str(cached)
    name = ""
    try:
        resp = _http_get(f"{host.rstrip('/')}/emby/Users/Me",
                         params={"api_key": user_token}, timeout=6)
        if resp.status_code == 200:
            name = str((resp.json() or {}).get("Name") or "")
    except Exception as exc:
        logger.debug("[PlayProxy] 解析 Emby 用户失败: %s", exc)
    # 成功结果缓存 30 分钟，失败负缓存 5 分钟（\x00 哨兵，TTLCache 不存空串）
    with _pp_user_cache_lock:
        _pp_user_cache.set(key, name or "\x00", 1800 if name else 300)
    return name


# 会话列表短缓存（兜底反推用户用，10 秒）
_pp_sessions_cache = _TTLCache()


def _resolve_user_by_session(host: str, api_key: str, item_id: str, device_id: str = "") -> str:
    """用户反查兜底：管理 key 拉 /emby/Sessions，按 正在播放的 item / 设备ID 匹配出用户名。

    匹配优先级（都讲求精确，宁可空也不猜）：
    1. 会话的 NowPlayingItem.Id == item_id → 该会话用户
    2. 会话的 DeviceId == 播放请求里的 deviceId（每台设备+客户端唯一）→ 该设备用户
       （同名用户多会话取其一；多个不同用户名则放弃，防串号）
    """
    if not host or not api_key:
        return ""
    skey = f"s:{host}"
    sessions = _pp_sessions_cache.get(skey)
    if sessions is None:
        sessions = []
        try:
            resp = _http_get(f"{host.rstrip('/')}/emby/Sessions",
                             params={"api_key": api_key}, timeout=6)
            if resp.status_code == 200:
                sessions = resp.json() or []
        except Exception as exc:
            logger.debug("[PlayProxy] 拉 Emby Sessions 失败: %s", exc)
        _pp_sessions_cache.set(skey, sessions, 10)
    # 1. 按正在播放的 item 精确匹配
    if item_id:
        for s in sessions:
            npi = s.get("NowPlayingItem") or {}
            if str(npi.get("Id") or "") == str(item_id):
                name = str(s.get("UserName") or "")
                if name:
                    return name
    # 2. 按设备 ID 匹配
    if device_id:
        matched = [s for s in sessions
                   if str(s.get("DeviceId") or "") == str(device_id) and s.get("UserName")]
        if matched:
            # 正在播放的会话优先
            playing = [s for s in matched if s.get("NowPlayingItem")]
            names = {str(s.get("UserName")) for s in (playing or matched)}
            if len(names) == 1:
                return names.pop()
    return ""


def _resolve_emby_item_name(host: str, api_key: str, item_id: str) -> str:
    """按 item id 取展示名（管理 key），带缓存；失败返回 ""。

    剧集拼「剧名 S01E12 第12集」，电影直接用片名。
    """
    if not host or not api_key or not item_id:
        return ""
    key = f"i:{host}|{item_id}"
    cached = _pp_item_name_cache.get(key)
    if cached is not None:
        return "" if cached == "\x00" else str(cached)
    name = ""
    try:
        resp = _http_get(f"{host.rstrip('/')}/emby/Items",
                         params={"Ids": item_id, "api_key": api_key,
                                 "Fields": "Name,SeriesName,ParentIndexNumber,IndexNumber,ProductionYear"},
                         timeout=6)
        if resp.status_code == 200:
            items = (resp.json() or {}).get("Items") or []
            if items:
                it = items[0]
                base = str(it.get("Name") or "")
                series = str(it.get("SeriesName") or "")
                if series:
                    # 剧集：剧名 + S01E12 + 集名
                    s_no = it.get("ParentIndexNumber")
                    e_no = it.get("IndexNumber")
                    se = ""
                    if isinstance(s_no, int) and isinstance(e_no, int):
                        se = f" S{s_no:02d}E{e_no:02d}"
                    name = f"{series}{se} {base}".strip()
                else:
                    year = it.get("ProductionYear")
                    name = f"{base} ({year})" if year else base
    except Exception as exc:
        logger.debug("[PlayProxy] 取 item 名称失败 %s: %s", item_id, exc)
    _pp_item_name_cache.set(key, name or "\x00", 3600 if name else 300)
    return name


class PlayProxyManager:
    """播放代理总控：账号、映射、缓存、代理端口、副本清理调度。"""

    def __init__(self):
        self._lock = threading.Lock()
        self._servers = {}          # port -> (ThreadingHTTPServer, thread)
        self._accounts = {}         # name -> PlayAccount115
        self._url_cache = _TTLCache()
        self._item_path_cache = _TTLCache()
        self.config = load_playback_config()
        self.registry = PlayCopyRegistry()
        self._stop_event = threading.Event()
        self._scheduler_thread = None
        self._last_clean_mark = {}  # account -> 'YYYY-MM-DD'
        self.access_log = PlayAccessLog()
        # 活跃播放登记： (device_id, item_id) -> {"account", "server", "ts"}，用于账号并发阈值路由
        self._active_plays = {}
        self._active_plays_lock = threading.Lock()
        self._active_plays_file = ACTIVE_PLAYS_FILE
        self._sessions_cache = {}   # host -> {"ts": float, "sessions": list|None}
        self._sessions_lock = threading.Lock()
        self._sessions_inflight = {}  # host -> {"event": Event, "sessions": list|None}
        self._load_active_plays()
        # 后台异步执行器：访问记录落盘 / 活跃登记落盘等非关键路径操作不阻塞 302 起播
        self._bg_queue = queue.Queue()
        self._bg_thread = threading.Thread(target=self._bg_worker, name="play-proxy-bg", daemon=True)
        self._bg_thread.start()
        # 活跃登记落盘节流状态
        self._active_plays_save_lock = threading.Lock()
        self._last_active_plays_save = 0.0
        # 跨号秒传失败负缓存：(play.name, rel_path.lower()) -> 失败时间戳标记，冷却期内跳过重试
        self._transfer_fail_cache = _TTLCache()
        # 同片并发起播合并（Singleflight）：防止播放器瞬间并发 HEAD+GET 重复跑上游 API 与秒传
        self._inflight_lock = threading.Lock()
        self._inflight_resolves = {}
        # 下一集后台预热去重缓存与每账号限频窗口
        self._prewarm_cache = _TTLCache()
        self._prewarm_rate_lock = threading.Lock()
        self._prewarm_timestamps = {}  # account_name -> [monotonic_ts...]
        # PlaybackInfo 拦截预热去重缓存与并发上限护栏（最多 4 个并发后台预热，避免线程膨胀）
        self._playback_info_prewarm_cache = _TTLCache()
        self._playback_info_prewarm_sem = threading.BoundedSemaphore(4)
        # 优先级链「有文件源账号」提示缓存：(候选元组, 顶层目录) -> 上次命中的账号名
        self._priority_holder_hint = _TTLCache()
        # 客户端异常高频刷流检测（5 分钟不同影片数告警，仅日志不拦截正常观影）
        self._client_burst_lock = threading.Lock()
        self._client_cold_items = {}   # actor_key -> [(ts, item_id)...]
        self._client_burst_warned = {} # actor_key -> last_warn_ts
        # 异地公网 IP -> 最近使用的 115 播放小号粘性映射（同 IP 连播优先粘同一小号）
        self._ip_account_sticky = _TTLCache()
        # 异地公网 IP 归属城市 -> 最近使用的 115 播放小号粘性映射（开启同城亲和分流时生效）
        self._city_account_sticky = _TTLCache()

    # ---------- 配置 ----------
    def reload(self):
        apply_log_level()
        with self._lock:
            self.stop_servers()
            self.config = load_playback_config()
            self._accounts = {}
            self._url_cache.clear()
            self._item_path_cache.clear()
            # 目录 cid 磁盘缓存：账号重建（reload/重启）后仍可复用，冷启动免逐级列目录
            self._dir_store = _DirCidStore()
            for conf in self.config.get("accounts_115") or []:
                name = str(conf.get("name") or "").strip()
                if name:
                    self._accounts[name] = PlayAccount115(name, conf, dir_store=self._dir_store)
            for conf in self.config.get("accounts_123") or []:
                name = str(conf.get("name") or "").strip()
                if name:
                    self._accounts[name] = PlayAccount123(name, conf)
            for conf in self.config.get("accounts_guangya") or []:
                name = str(conf.get("name") or "").strip()
                if name:
                    self._accounts[name] = PlayAccountGuangya(name, conf)
        if self.config.get("enabled"):
            self.start_servers()
        self.ensure_scheduler()

    def status(self) -> dict:
        # 仅在锁内做内存快照，网络请求（查 Emby /Sessions）与账号状态拼装放锁外，避免阻塞 reload/并发查询
        with self._lock:
            enabled = bool(self.config.get("enabled"))
            emby_servers = list(self.config.get("emby_servers") or [])
            running_ports = set(self._servers.keys())
            account_objs = list(self._accounts.values())

        servers = []
        for conf in emby_servers:
            port = int(conf.get("proxy_port") or 0)
            servers.append({
                "name": conf.get("name") or "",
                "proxy_port": port,
                "mounted_path": f"/playproxy/{conf.get('name') or ''}",
                "switch": bool(conf.get("switch")),
                "running": port in running_ports,
            })
        # 取第一个启用的入口 host/api_key，用于并发统计（查 Emby Sessions）
        stats_server = next(
            (c for c in emby_servers if c.get("switch") and c.get("host") and c.get("api_key")), None)
        concurrency = self._account_concurrency(stats_server)
        remote_ips = self._account_active_remote_ips(stats_server)
        accounts = []
        for a in account_objs:
            s = a.status()
            s["active_plays"] = concurrency.get(a.name, 0)
            s["active_remote_ips"] = len(remote_ips.get(a.name, ()))
            accounts.append(s)
        return {
            "enabled": enabled,
            "servers": servers,
            "accounts": accounts,
            "url_cache": self._url_cache.stats(),
            "play_copies": self.registry.all(),
        }

    def dashboard_summary(self) -> dict:
        """首页零网络 I/O 摘要：仅读内存快照与本地访问日志，严禁发起 Emby/网盘请求。"""
        with self._lock:
            enabled = bool(self.config.get("enabled"))
            emby_servers = list(self.config.get("emby_servers") or [])
            running_ports = set(self._servers.keys())
            account_objs = list(self._accounts.values())

        servers = []
        servers_ok = 0
        for conf in emby_servers:
            name = str(conf.get("name") or "")
            try:
                port = int(conf.get("proxy_port") or 0)
            except (TypeError, ValueError):
                port = 0
            switch = bool(conf.get("switch"))
            running = bool(port and port in running_ports)
            ok = bool(enabled and (running if port else switch))
            if ok:
                servers_ok += 1
            servers.append({
                "name": name,
                "proxy_port": port,
                "mounted_path": f"/playproxy/{name}",
                "switch": switch,
                "running": running,
                "ok": ok,
            })

        accounts = []
        accounts_ok = 0
        accounts_cooldown = 0
        for a in account_objs:
            s = a.status()
            avail = bool(s.get("available"))
            if avail:
                accounts_ok += 1
            if float(s.get("risk_cooldown_remaining") or 0) > 0:
                accounts_cooldown += 1
            s["active_plays"] = 0
            s["active_remote_ips"] = 0
            accounts.append(s)

        active_plays_total = 0
        if enabled:
            now_ts = time.time()
            cached_active_keys = None
            cached_playing_items = None
            stats_server = next(
                (c for c in emby_servers if c.get("switch") and c.get("host")), None
            )
            if stats_server:
                stats_host = str(stats_server.get("host") or "").rstrip("/")
                sessions_lock = getattr(self, "_sessions_lock", None)
                if sessions_lock is not None:
                    with sessions_lock:
                        ent = self._sessions_cache.get(stats_host)
                else:
                    ent = self._sessions_cache.get(stats_host)
                if (
                    ent
                    and ent.get("sessions") is not None
                    and (now_ts - float(ent.get("ts") or 0)) < _EMBY_SESSIONS_TTL
                ):
                    cached_active_keys = set()
                    for sess in ent["sessions"]:
                        npi = sess.get("NowPlayingItem") or {}
                        if not npi.get("Id"):
                            continue
                        cached_active_keys.add(
                            (str(sess.get("DeviceId") or "").lower(), str(npi.get("Id")))
                        )
                    cached_playing_items = {it for (_d, it) in cached_active_keys}

            stale = now_ts - _ACTIVE_PLAY_TTL
            per_account = {}
            with self._active_plays_lock:
                for key, rec in self._active_plays.items():
                    if float(rec.get("ts") or 0) < stale:
                        continue
                    if cached_active_keys is not None:
                        exact = (str(key[0]).lower(), str(key[1])) in cached_active_keys
                        if not exact and str(key[1]) not in cached_playing_items:
                            continue
                    acc_name = str(rec.get("account") or "")
                    if acc_name:
                        per_account[acc_name] = per_account.get(acc_name, 0) + 1
                    active_plays_total += 1
            for s in accounts:
                s["active_plays"] = per_account.get(str(s.get("name") or ""), 0)

        url_cache_stats = self._url_cache.stats()
        play_copies_count = len(self.registry.all())

        now_ts = time.time()
        cutoff = now_ts - 86400
        redirect_24h = 0
        blocked_24h = 0
        other_24h = 0
        all_records = self.access_log.recent(_PLAY_ACCESS_MAX)
        for r in all_records:
            ts = float(r.get("ts") or 0)
            if ts < cutoff:
                continue
            n = int(r.get("count") or 1)
            action = str(r.get("action") or "")
            if action == "302直链":
                redirect_24h += n
            elif action in ("异地拦截", "客户端拦截"):
                blocked_24h += n
            else:
                other_24h += n

        last_access = None
        if all_records:
            latest = all_records[0]
            latest_ts = float(latest.get("ts") or 0)
            last_access = {
                "time": time.strftime("%H:%M", time.localtime(latest_ts)) if latest_ts > 0 else "",
                "entry": str(latest.get("entry") or ""),
                "user": str(latest.get("user") or ""),
                "item_name": str(latest.get("item_name") or ""),
                "action": str(latest.get("action") or ""),
                "account": str(latest.get("account") or ""),
            }

        servers_total = len(servers)
        accounts_total = len(accounts)
        state_label, state_tone = _compute_proxy_state(
            enabled, servers_ok, servers_total, accounts_ok, accounts_total, accounts_cooldown
        )
        return {
            "enabled": enabled,
            "state_label": state_label,
            "state_tone": state_tone,
            "servers": servers,
            "servers_ok": servers_ok,
            "servers_total": servers_total,
            "accounts": accounts,
            "accounts_ok": accounts_ok,
            "accounts_total": accounts_total,
            "accounts_cooldown": accounts_cooldown,
            "active_plays": active_plays_total,
            "cache_alive": int(url_cache_stats.get("alive") or 0),
            "cache_entries": int(url_cache_stats.get("entries") or 0),
            "play_copies_count": play_copies_count,
            "redirect_24h": redirect_24h,
            "blocked_24h": blocked_24h,
            "other_24h": other_24h,
            "total_24h": redirect_24h + blocked_24h + other_24h,
            "last_access": last_access,
        }

    def get_server_conf(self, name: str):
        for conf in self.config.get("emby_servers") or []:
            if str(conf.get("name") or "") == str(name or ""):
                return conf
        return None

    # ---------- 异地 302 策略辅助 ----------
    def _is_remote_client_ip(self, client_ip: str) -> bool:
        """判断请求是否来自外网异地公网 IP（非内网/回环/本地白名单）。"""
        cfg = getattr(self, "config", None) or {}
        extra_cidrs = str(cfg.get("remote_local_cidrs") or "")
        return not _is_local_or_whitelisted_ip(client_ip, extra_cidrs=extra_cidrs)

    def _get_remote_max_ips_per_account(self) -> int:
        cfg = getattr(self, "config", None) or {}
        try:
            return max(0, int(cfg.get("remote_max_ips_per_account") or 0))
        except (TypeError, ValueError):
            return 0

    def _is_remote_primary_fallback_blocked(self) -> bool:
        cfg = getattr(self, "config", None) or {}
        if "remote_block_primary_fallback" not in cfg:
            return bool(DEFAULT_PLAYBACK_PROXY_CONFIG.get("remote_block_primary_fallback", True))
        return bool(cfg.get("remote_block_primary_fallback"))

    def _is_remote_city_affinity_enabled(self) -> bool:
        cfg = getattr(self, "config", None) or {}
        if "remote_city_affinity" not in cfg:
            return bool(DEFAULT_PLAYBACK_PROXY_CONFIG.get("remote_city_affinity", False))
        return bool(cfg.get("remote_city_affinity"))

    def _record_ip_sticky(self, client_ip: str, account_name: str):
        norm_ip = _normalize_client_ip(client_ip)
        if not norm_ip or not account_name or not self._is_remote_client_ip(norm_ip):
            return
        acct = getattr(self, "_accounts", {}).get(str(account_name))
        if acct is not None and getattr(acct, "cloud", "115") != "115":
            return
        sticky = getattr(self, "_ip_account_sticky", None)
        if sticky is not None:
            sticky.set(norm_ip, str(account_name), _IP_STICKY_TTL)
        if self._is_remote_city_affinity_enabled():
            city = get_cached_ip_city(norm_ip, warmup=True)
            city_sticky = getattr(self, "_city_account_sticky", None)
            if city and city_sticky is not None:
                city_sticky.set(city, str(account_name), _IP_STICKY_TTL)

    def _get_ip_sticky(self, client_ip: str) -> str:
        norm_ip = _normalize_client_ip(client_ip)
        if not norm_ip:
            return ""
        sticky = getattr(self, "_ip_account_sticky", None)
        if sticky is None:
            return ""
        return str(sticky.get(norm_ip) or "")

    def _get_city_sticky(self, city: str) -> str:
        if not city:
            return ""
        sticky = getattr(self, "_city_account_sticky", None)
        if sticky is None:
            return ""
        return str(sticky.get(city) or "")

    def _accounts_sticky_to_other_cities(self, city: str) -> set:
        sticky = getattr(self, "_city_account_sticky", None)
        if sticky is None or not city:
            return set()
        return {str(acc) for c, acc in sticky.items() if c and c != city and acc}

    def _is_account_allowed_for_remote_ip(self, acct, client_ip: str) -> bool:
        """校验账号级外网地域白名单（Fail-Closed）。

        - 账号未配置 allowed_regions：直接放行（0ms，不查归属地）；
        - 内网 / 本地白名单 IP：直接放行（0ms）；
        - 外网公网 IP：优先读 24h 内存缓存，冷启动未命中时同步快查一次，不匹配或查询失败一律拒绝。
        """
        if acct is None:
            return False
        tokens = getattr(acct, "_allowed_region_tokens", None)
        if tokens is None:
            tokens = _parse_allowed_regions(getattr(acct, "allowed_regions", ""))
        if not tokens:
            return True
        norm_ip = _normalize_client_ip(client_ip)
        if not norm_ip or not self._is_remote_client_ip(norm_ip):
            return True
        raw_region = get_ip_region_sync(norm_ip)
        allowed = _region_matches_allowed(raw_region, tokens)
        if not allowed:
            logger.info(
                "[PlayProxy] 账号 %s 地域白名单(%s)拦截异地 IP %s（归属地: %s）",
                getattr(acct, "name", "?"),
                getattr(acct, "allowed_regions", ",".join(tokens)),
                norm_ip,
                raw_region or "未知",
            )
        return allowed

    def _account_active_remote_ips(self, server_conf: dict = None) -> dict:
        """返回各 115 账号当前活跃的异地公网 IP 集合：{account_name: set(ip)}。"""
        # 先借 _account_concurrency 清理过期与已停播会话
        if getattr(self, "_active_plays_lock", None) is None or getattr(self, "_active_plays", None) is None:
            return {}
        try:
            self._account_concurrency(server_conf)
        except Exception:
            pass
        result: dict = {}
        with self._active_plays_lock:
            for rec in self._active_plays.values():
                acc = rec.get("account") or ""
                ip = _normalize_client_ip(rec.get("ip") or "")
                if not acc or not ip:
                    continue
                if self._is_remote_client_ip(ip):
                    result.setdefault(acc, set()).add(ip)
        return result

    def _order_115_candidates_for_remote_ip(self, candidates, client_ip: str, server_conf: dict = None,
                                            counts: dict = None, preserve_order_on_tie: bool = False,
                                            strict_priority_order: bool = False):
        """按异地防风控策略筛选并排序候选 115 账号。

        规则：
        1. 跳过不可用与处于风控冷却期的账号；
        2. 若配置了 remote_max_ips_per_account > 0，且该账号当前异地 IP 已达上限（且不含当前 IP），则跳过；
        3. 排序优先级：当前 IP 粘性匹配 > 当前活跃异地 IP 数最少 > 当前并发数最少 > 原序/随机。
        """
        norm_ip = _normalize_client_ip(client_ip)
        remote_ip_map = self._account_active_remote_ips(server_conf)
        max_ips = self._get_remote_max_ips_per_account()
        sticky_acc = self._get_ip_sticky(norm_ip)
        city_affinity = self._is_remote_city_affinity_enabled()
        client_city = get_cached_ip_city(norm_ip, warmup=True) if city_affinity else ""
        city_sticky_acc = self._get_city_sticky(client_city) if client_city else ""
        other_city_sticky_accts = self._accounts_sticky_to_other_cities(client_city) if client_city else set()
        scored = []
        for idx, acct in enumerate(candidates):
            if not getattr(acct, "available", False):
                continue
            if callable(getattr(acct, "is_risk_cooled_down", None)) and acct.is_risk_cooled_down():
                logger.info(
                    "[PlayProxy] %s 处于账号级风控熔断期（剩余 %.0fs），跳过分配（client_ip=%s）",
                    acct.name, acct.risk_cooldown_remaining(), norm_ip or "-",
                )
                continue
            if not self._is_account_allowed_for_remote_ip(acct, norm_ip):
                continue
            acct_ips = remote_ip_map.get(acct.name, set())
            already_on = bool(norm_ip and norm_ip in acct_ips)
            if max_ips > 0 and not already_on and len(acct_ips) >= max_ips:
                logger.info(
                    "[PlayProxy] 账号 %s 当前异地 IP 数 %d >= 上限 %d，跳过（client_ip=%s）",
                    acct.name, len(acct_ips), max_ips, norm_ip or "-",
                )
                continue
            if strict_priority_order:
                scored.append((idx, acct))
                continue
            ip_count = len(acct_ips)
            play_count = (counts or {}).get(acct.name, 0)
            tie = idx if preserve_order_on_tie else random.random()
            if client_city:
                acct_cities = {get_cached_ip_city(ip, warmup=True) for ip in acct_ips}
                same_city_active = client_city in acct_cities
                other_cities_count = len({c for c in acct_cities if c and c != client_city})
                other_sticky_penalty = 1 if acct.name in other_city_sticky_accts else 0
                if already_on or (sticky_acc and sticky_acc == acct.name):
                    tier = 0
                elif (same_city_active and other_cities_count == 0) or (
                    city_sticky_acc and city_sticky_acc == acct.name and ip_count == 0
                ):
                    tier = 1
                elif ip_count == 0:
                    tier = 2
                elif same_city_active:
                    tier = 3
                else:
                    tier = 4
                scored.append(((tier, other_cities_count, other_sticky_penalty, ip_count, play_count, tie), acct))
            else:
                sticky_rank = 0 if (already_on or (sticky_acc and sticky_acc == acct.name)) else 1
                scored.append(((sticky_rank, ip_count, play_count, tie), acct))
        scored.sort(key=lambda item: item[0])
        return [acct for _, acct in scored]

    # ---------- 解析主流程 ----------
    def resolve_play_url(self, server_conf: dict, item_id: str, user_agent: str = "",
                         meta: dict = None, media_source_id: str = "", client_ip: str = ""):
        """根据 Emby item id 解析出最终播放 URL；失败返回 None（调用方应回退反代）。

        user_agent: 播放器 UA，115 CDN 直链签名与 UA 绑定，必须用播放器自己的 UA 生成。
        meta: 可选字典，命中时回填 {"account": 实际出链账号名/来源描述}，用于访问记录展示。
        media_source_id: Emby 播放请求里的 MediaSourceId（多版本选择），空则取默认源。
        client_ip: 客户端来源 IP，用于 115 直链 IP 级缓存隔离与异地防风控策略。
        """
        host = str(server_conf.get("host") or "").rstrip("/")
        norm_ip = _normalize_client_ip(client_ip)
        inflight_lock = getattr(self, "_inflight_lock", None)
        inflight_map = getattr(self, "_inflight_resolves", None)
        extra_kwargs = {"client_ip": norm_ip} if norm_ip else {}
        if inflight_lock is None or inflight_map is None:
            return self._resolve_play_url_uncached_flight(
                server_conf, item_id, user_agent=user_agent, meta=meta,
                media_source_id=media_source_id, **extra_kwargs,
            )

        # flight_key 纳入 client_ip：不同外网 IP 并发点播同一影片时不共享同一条 115 签名直链
        flight_key = (host, str(item_id), str(media_source_id or ""), str(user_agent or ""), norm_ip)
        leader = False
        with inflight_lock:
            flight = inflight_map.get(flight_key)
            if flight is None:
                flight = {"event": threading.Event(), "url": None, "account": "", "remote_blocked": False}
                inflight_map[flight_key] = flight
                leader = True
        if not leader:
            flight["event"].wait(timeout=30)
            if meta is not None:
                if flight.get("account"):
                    meta["account"] = flight["account"]
                if flight.get("remote_blocked"):
                    meta["remote_blocked"] = True
            return flight.get("url")

        local_meta = {"_is_prewarm": True} if (meta and meta.get("_is_prewarm")) else {}
        try:
            url = self._resolve_play_url_uncached_flight(
                server_conf, item_id, user_agent=user_agent, meta=local_meta,
                media_source_id=media_source_id, **extra_kwargs,
            )
            flight["url"] = url
            flight["account"] = str(local_meta.get("account") or "")
            flight["remote_blocked"] = bool(local_meta.get("remote_blocked"))
            if meta is not None and local_meta:
                for k, v in local_meta.items():
                    if k != "_is_prewarm":
                        meta[k] = v
            return url
        finally:
            flight["event"].set()
            with inflight_lock:
                if inflight_map.get(flight_key) is flight:
                    inflight_map.pop(flight_key, None)

    def _resolve_path_to_url(self, server_conf: dict, media_path: str, user_agent: str = "",
                             meta: dict = None, client_ip: str = ""):
        server_name = server_conf.get("name") or "?"
        media_path = str(media_path or "").replace("\\", "/")
        if not media_path:
            return None, False
        logger.debug("[PlayProxy] 入口「%s」尝试解析路径: %s", server_name, media_path)

        # strm 内容本身就是 URL（如 AList 直链）：直接 302，无需映射
        if media_path.lower().startswith(("http://", "https://")):
            logger.info("[PlayProxy] 入口「%s」为 URL 型 strm，直接 302: %s", server_name, media_path)
            if meta is not None:
                meta["account"] = "strm直链"
            return media_path, True

        rules = parse_filepath_mapping(server_conf.get("filepath_mapping") or "")
        for prefix, src_names, play_names, thresholds, http_base, relay in rules:
            if not media_path.startswith(prefix):
                continue
            remainder = media_path[len(prefix):]
            if http_base is not None:
                if relay:
                    continue  # relay 规则走 resolve_play_relay（服务端代拉流）
                url = http_base + quote(remainder)
                logger.debug("[PlayProxy] 入口「%s」命中 HTTP 映射 %s -> %s", server_name, prefix, url)
                # 服务端代拉 302：HEAD 上游拿到最终 CDN 直链再给播放器（Redia 同款，填内网地址也能外网看）
                if meta is not None:
                    meta["account"] = "HTTP映射"
                return self._resolve_http_redirect(url, user_agent), True
            if not src_names:
                continue
            if thresholds:
                logger.debug("[PlayProxy] 入口「%s」命中优先级链 %s => %s，相对路径: %s",
                             server_name, prefix,
                             " > ".join(f"{n}@{t}" if t is not None else n for n, t in zip(src_names, thresholds)),
                             remainder)
            else:
                logger.debug("[PlayProxy] 入口「%s」命中映射 %s => %s%s，相对路径: %s",
                             server_name, prefix, ",".join(src_names),
                             f" >> {','.join(play_names)}" if play_names else "", remainder)
            url = self._resolve_account_url(src_names, play_names, remainder, user_agent, meta,
                                            thresholds=thresholds, server_conf=server_conf,
                                            client_ip=client_ip)
            if url:
                return url, True
            logger.info("[PlayProxy] 入口「%s」映射命中但解析直链失败: %s", server_name, media_path)
            return None, True
        logger.debug("[PlayProxy] 入口「%s」路径未命中任何映射: %s", server_name, media_path)
        return None, False

    def _resolve_play_url_uncached_flight(self, server_conf: dict, item_id: str, user_agent: str = "",
                                          meta: dict = None, media_source_id: str = "", client_ip: str = ""):
        server_name = server_conf.get("name") or "?"
        host = str(server_conf.get("host") or "").rstrip("/")
        api_key = str(server_conf.get("api_key") or "")
        if not host or not api_key:
            logger.info("[PlayProxy] 入口「%s」缺 host/api_key，放弃拦截 item=%s", server_name, item_id)
            return None

        cache_key = f"item:{host}:{item_id}:{media_source_id}"
        media_path = self._item_path_cache.get(cache_key)
        if media_path is None:
            media_path = EmbyClient(host, api_key).item_path(item_id, media_source_id)
            if media_path:
                self._item_path_cache.set(cache_key, media_path, 600)
        if not media_path:
            logger.info("[PlayProxy] 入口「%s」Emby 未取到 item 路径 item=%s，放弃拦截", server_name, item_id)
            return None

        primary_norm = str(media_path).replace("\\", "/")
        url, _matched = self._resolve_path_to_url(
            server_conf, primary_norm, user_agent=user_agent, meta=meta, client_ip=client_ip,
        )
        if url:
            return url

        failover_enabled = bool((self.config or {}).get("cross_source_failover", False))
        if not failover_enabled:
            if _matched:
                logger.info("[PlayProxy] 入口「%s」映射命中但解析直链失败，回退反代: %s", server_name, primary_norm)
            return None

        primary_blocked = bool(meta and meta.get("remote_blocked"))
        primary_account = str((meta or {}).get("account") or "")
        sources_cache_key = f"item_sources:{host}:{item_id}"
        cached_sources = self._item_path_cache.get(sources_cache_key)
        if not isinstance(cached_sources, list) or not cached_sources:
            cached_sources = EmbyClient(host, api_key).item_media_sources(item_id, media_source_id)
            if cached_sources:
                self._item_path_cache.set(sources_cache_key, cached_sources, 600)

        seen_paths = {primary_norm}
        for _alt_id, alt_path in cached_sources or []:
            alt_norm = str(alt_path or "").replace("\\", "/")
            if not alt_norm or alt_norm in seen_paths:
                continue
            seen_paths.add(alt_norm)
            alt_meta = {"_is_prewarm": True} if (meta and meta.get("_is_prewarm")) else {}
            alt_url, alt_matched = self._resolve_path_to_url(
                server_conf, alt_norm, user_agent=user_agent, meta=alt_meta, client_ip=client_ip,
            )
            if alt_url:
                alt_acct = str(alt_meta.get("account") or "")
                logger.warning(
                    "[PlayProxy] 入口「%s」主源失败，跨源容灾切换成功 item=%s: %s -> %s (account=%s)",
                    server_name, item_id, primary_norm, alt_norm, alt_acct or "-",
                )
                if meta is not None:
                    meta.pop("remote_blocked", None)
                    for k, v in alt_meta.items():
                        if k != "_is_prewarm":
                            meta[k] = v
                    meta["account"] = f"{alt_acct}[容灾]" if alt_acct else "容灾切换"
                    meta["failover_from"] = primary_norm
                return alt_url
            if alt_matched:
                logger.info("[PlayProxy] 入口「%s」备源同样解析失败 item=%s: %s", server_name, item_id, alt_norm)

        # 所有备源均失败：恢复主源的风控拦截/账号信息，避免丢失 503 保护
        if meta is not None:
            if primary_blocked:
                meta["remote_blocked"] = True
            if primary_account:
                meta["account"] = primary_account
        return None

    def prime_item_paths_from_playback_info(self, server_conf: dict, item_id: str,
                                            payload_bytes: bytes, preferred_ms_id: str = ""):
        """从 Emby /PlaybackInfo JSON 响应同步预填 _item_path_cache（纯内存 <0.1ms，无网络开销）。

        Returns:
            (target_ms_id, target_path) 供后续决定是否触发后台云盘直链预热。
        """
        host = str((server_conf or {}).get("host") or "").rstrip("/")
        item_cache = getattr(self, "_item_path_cache", None)
        if not host or not item_id or not payload_bytes or item_cache is None:
            return "", ""
        try:
            data = json.loads(payload_bytes.decode("utf-8", errors="ignore"))
        except Exception:
            return "", ""
        if not isinstance(data, dict):
            return "", ""
        sources = data.get("MediaSources") or []
        if not isinstance(sources, list):
            return "", ""
        pref_l = str(preferred_ms_id or "").strip().lower()
        default_pair = ("", "")
        preferred_pair = ("", "")
        cached_pairs = []
        seen_paths = set()
        for s in sources:
            if not isinstance(s, dict):
                continue
            ms_path = str(s.get("Path") or "").strip()
            if not ms_path:
                continue
            ms_id = str(s.get("Id") or "").strip()
            if ms_id:
                item_cache.set(f"item:{host}:{item_id}:{ms_id}", ms_path, 600)
            norm = ms_path.replace("\\", "/")
            if norm not in seen_paths:
                seen_paths.add(norm)
                cached_pairs.append((ms_id, ms_path))
            if not default_pair[1]:
                default_pair = (ms_id, ms_path)
            if pref_l and ms_id.lower() == pref_l and not preferred_pair[1]:
                preferred_pair = (ms_id, ms_path)
        if cached_pairs:
            item_cache.set(f"item_sources:{host}:{item_id}", cached_pairs, 600)
        if default_pair[1]:
            item_cache.set(f"item:{host}:{item_id}:", default_pair[1], 600)
        return preferred_pair if preferred_pair[1] else default_pair

    def schedule_playback_info_prewarm(self, server_conf: dict, item_id: str, payload_bytes: bytes,
                                       user_agent: str = "", client_ip: str = "",
                                       media_source_id: str = "", is_playback: bool = True) -> bool:
        """拦截 /PlaybackInfo 响应：立即预填 item 路径缓存，并在真实点播意图下异步预热云盘定位与直链。

        - 仅浏览详情页且未指定具体版本（IsPlayback=false 且无 MediaSourceId）时只填 _item_path_cache；
        - 真实点播意图（IsPlayback!=false，或像 SenPlayer 一样带明确 MediaSourceId=...）且命中云盘映射时，
          在受并发护栏保护的后台线程提前跑 resolve_play_url，播放器随后发起 /stream 时直接命中 _url_cache
          或合并进同一 Singleflight，显著压低冷启 302 耗时。
        """
        target_ms_id, target_path = self.prime_item_paths_from_playback_info(
            server_conf, item_id, payload_bytes, preferred_ms_id=media_source_id,
        )
        # 兼容 SenPlayer 等客户端：点播放时发 IsPlayback=false&MediaSourceId=mediasource_xxx
        has_explicit_ms = bool(str(media_source_id or "").strip())
        if (not is_playback and not has_explicit_ms) or not target_path:
            return False
        cfg = getattr(self, "config", None) or {}
        if not cfg.get("prewarm_playback_info", _PREWARM_PLAYBACK_INFO_DEFAULT):
            return False
        norm_path = str(target_path).replace("\\", "/")
        if norm_path.lower().startswith(("http://", "https://")):
            return False
        # 仅当命中云盘账号映射时才值得异步预热（未映射/本地透传/HTTP直跳无需预热）
        rules = parse_filepath_mapping((server_conf or {}).get("filepath_mapping") or "")
        matched_cloud = False
        for prefix, src_names, _play_names, _thresholds, http_base, _relay in rules:
            if norm_path.startswith(prefix):
                matched_cloud = bool(src_names and http_base is None)
                break
        if not matched_cloud:
            return False

        host = str((server_conf or {}).get("host") or "").rstrip("/")
        norm_ip = _normalize_client_ip(client_ip)
        dedup_cache = getattr(self, "_playback_info_prewarm_cache", None)
        dedup_key = (host, str(item_id), str(target_ms_id or ""), str(user_agent or ""), norm_ip)
        if dedup_cache is not None:
            if dedup_cache.get(dedup_key):
                return False
            dedup_cache.set(dedup_key, True, _PLAYBACK_INFO_PREWARM_DEDUP_SECONDS)

        sem = getattr(self, "_playback_info_prewarm_sem", None)
        if sem is not None and not sem.acquire(blocking=False):
            return False

        logger.info("[PlayProxy] PlaybackInfo 异步预热触发: item=%s msid=%s", item_id, target_ms_id or "-")

        def _worker():
            t0 = time.monotonic()
            try:
                stop_ev = getattr(self, "_stop_event", None)
                if stop_ev is not None and stop_ev.is_set():
                    return
                url = self.resolve_play_url(
                    server_conf, item_id, user_agent=user_agent,
                    meta={"_is_prewarm": True},
                    media_source_id=target_ms_id,
                    client_ip=norm_ip,
                )
                if url:
                    logger.info(
                        "[PlayProxy] PlaybackInfo 异步预热完成: item=%s 耗时=%.0fms",
                        item_id, (time.monotonic() - t0) * 1000.0,
                    )
            except Exception as exc:
                logger.debug("[PlayProxy] PlaybackInfo 异步预热跳过(item=%s): %s", item_id, exc)
            finally:
                if sem is not None:
                    sem.release()

        t = threading.Thread(target=_worker, name="play-proxy-pb-prewarm", daemon=True)
        t.start()
        return True

    def resolve_play_local_file(self, server_conf: dict, item_id: str, media_source_id: str = ""):
        """本地回源兜底：映射命中且文件在挂载路径真实存在时返回本地路径（流式播放）。"""
        host = str(server_conf.get("host") or "").rstrip("/")
        api_key = str(server_conf.get("api_key") or "")
        if not host or not api_key:
            return None
        cache_key = f"item:{host}:{item_id}:{media_source_id}"
        media_path = self._item_path_cache.get(cache_key)
        if media_path is None:
            media_path = EmbyClient(host, api_key).item_path(item_id, media_source_id)
            if media_path:
                self._item_path_cache.set(cache_key, media_path, 600)
        media_path = str(media_path or "").replace("\\", "/")
        if not media_path or media_path.lower().startswith(("http://", "https://")):
            return None
        for prefix, _src, _play, _thr, http_base, _relay in parse_filepath_mapping(server_conf.get("filepath_mapping") or ""):
            if http_base is None and media_path.startswith(prefix) and os.path.isfile(media_path):
                return media_path
        return None

    def resolve_play_relay(self, server_conf: dict, item_id: str, media_source_id: str = ""):
        """relay 规则：返回服务端代拉的上游 URL（内网 AList 等），无命中返回 None。"""
        host = str(server_conf.get("host") or "").rstrip("/")
        api_key = str(server_conf.get("api_key") or "")
        if not host or not api_key:
            return None
        cache_key = f"item:{host}:{item_id}:{media_source_id}"
        media_path = self._item_path_cache.get(cache_key)
        if media_path is None:
            media_path = EmbyClient(host, api_key).item_path(item_id, media_source_id)
            if media_path:
                self._item_path_cache.set(cache_key, media_path, 600)
        media_path = str(media_path or "").replace("\\", "/")
        if not media_path or media_path.lower().startswith(("http://", "https://")):
            return None
        for prefix, _src, _play, _thr, http_base, relay in parse_filepath_mapping(server_conf.get("filepath_mapping") or ""):
            if http_base is not None and relay and media_path.startswith(prefix):
                url = http_base + quote(media_path[len(prefix):])
                logger.info("[PlayProxy] relay 代拉流: %s -> %s", media_path, url)
                return url
        return None

    def _resolve_http_redirect(self, url: str, user_agent: str = ""):
        """服务端代拉 302（Redia 同款）：HEAD 上游 HTTP 映射地址，拿到最终直链后 302 给播放器。

        适用场景：映射填内网 AList 地址（如 http://192.168.1.10:5244/d/光鸭云盘/），
        播放器够不着内网地址，由本服务代拉一次拿到 CDN 最终直链（guangyacdn.com 等），
        播放器直连 CDN，既不暴露内网源、又不占本服务带宽。
        失败时回退返回原 url（保持直接 302 行为，内网场景仍可用）。
        """
        cache_key = f"redir:{url}"
        cached = self._url_cache.get(cache_key)
        if cached:
            return cached
        final = url
        try:
            r = _http_head(
                url,
                headers={"User-Agent": user_agent or _DEFAULT_UA},
                allow_redirects=True,
                timeout=20,
            )
            if r.url and r.url != url:
                final = r.url
        except Exception as exc:
            logger.warning("[PlayProxy] 代拉 302 失败 %s: %s，回退直接 302", url, exc)
            return url
        ttl = int(self.config.get("url_cache_expire") or 1800)
        self._url_cache.set(cache_key, final, ttl)
        if final != url:
            logger.info("[PlayProxy] 代拉 302: %s -> %s", url, final)
        return final

    def _resolve_account_url(self, src_name, play_name, rel_path: str, user_agent: str = "",
                             meta: dict = None, thresholds=None, server_conf: dict = None,
                             client_ip: str = ""):
        """按账号类型分发：123 走开放平台出链，115 走原逻辑。

        src_name / play_name 可为单个账号名或账号名列表（多号随机打乱尝试）。
        thresholds 非空时表示优先级链（按序 + 并发阈值路由，不随机）。
        """
        src_list = _as_list(src_name)
        play_list = _as_list(play_name)

        # 123 / 光鸭源优先逐个尝试（均不支持跨号秒传）
        rnd_src = [n for n in src_list if n]
        if not thresholds:
            random.shuffle(rnd_src)
        has_115 = False
        for name in rnd_src:
            acct = self._accounts.get(name)
            if acct is None:
                # 映射引用了没配置的账号名（常见：笔误，如账号叫「光鸭」映射写「光鸭云盘」）
                logger.warning("[PlayProxy] 映射引用了未配置的账号: %s（已配置: %s）",
                               name, "、".join(self._accounts) or "无")
                continue
            if getattr(acct, "cloud", "115") == "123":
                if play_list:
                    logger.warning("[PlayProxy] 123 账号不支持跨号秒传，忽略播放账号 %s", ",".join(play_list))
                url = self._resolve_123_url(acct, rel_path, user_agent)
                if url:
                    if meta is not None:
                        meta["account"] = f"{acct.name}(123)"
                    return url
                continue
            if getattr(acct, "cloud", "115") == "guangya":
                if play_list:
                    logger.warning("[PlayProxy] 光鸭账号不支持跨号秒传，忽略播放账号 %s", ",".join(play_list))
                url = self._try_guangya_fallback_115(acct, rel_path, user_agent, meta, client_ip=client_ip)
                if url:
                    return url
                # 限速判定缓存：命中直接跳过该账号，避免反复探测拖慢起播
                if self._guangya_slow_marked(acct.name):
                    logger.info("[PlayProxy] 光鸭账号 %s 处于限速缓存期，跳过", acct.name)
                    continue
                url, from_cache, cache_key = self._resolve_guangya_url(acct, rel_path, user_agent)
                if url:
                    # 缓存命中的链接此前已通过探测；新生成的链接探测一次
                    if from_cache or self._guangya_speed_ok(url, user_agent, acct.name):
                        if meta is not None:
                            meta["account"] = f"{acct.name}(光鸭)"
                        return url
                    # 探测不达标：驱逐该链接缓存，按映射顺序尝试下一个光鸭账号（镜像小号接管）
                    if cache_key:
                        self._url_cache.delete(cache_key)
                    logger.info("[PlayProxy] 光鸭账号 %s 限速，切换下一账号重试: %s", acct.name, rel_path)
                continue
            has_115 = True
        if not has_115:
            # 全是 123/光鸭源且都失败了：不再落入 115 逻辑刷「无可用 115 源账号」噪音
            return None
        return self._resolve_115_url(src_list, play_list, rel_path, user_agent, meta,
                                     thresholds=thresholds, server_conf=server_conf,
                                     client_ip=client_ip)

    def _resolve_123_url(self, account: "PlayAccount123", rel_path: str, user_agent: str = ""):
        if not account.available:
            logger.warning("[PlayProxy] 123 账号不可用: %s（%s）", account.name, account._init_error or "未配置账密")
            return None
        meta = account.locate_file(rel_path)
        if not meta:
            return None
        cache_key = f"url123:{account.name}:{meta['file_id']}"
        url = self._url_cache.get(cache_key)
        if url:
            logger.debug("[PlayProxy] 123 直链缓存命中: %s / %s", account.name, meta["name"])
            return url
        url = account.get_download_url(meta["file_id"], user_agent=user_agent)
        if url:
            ttl = int(self.config.get("url_cache_expire") or 1800)
            self._url_cache.set(cache_key, url, ttl)
            logger.info("[PlayProxy] 出链成功: 账号=%s(123) 文件=%s 缓存 %ds", account.name, meta["name"], ttl)
        return url

    def _try_guangya_fallback_115(self, gy_account, rel_path: str, user_agent: str,
                                  meta: dict = None, client_ip: str = ""):
        """光鸭限速应急劫持：先用配置的 115 账号按同相对路径模糊定位出 115 直链。

        配置 playback_proxy.guangya_fallback_115_account（115 账号名）非空时启用。
        115 未命中/不可用返回 None，调用方继续走光鸭原链路兜底（限速但可播）。
        """
        fb_name = str(self.config.get("guangya_fallback_115_account") or "").strip()
        if not fb_name:
            return None
        acct = self._accounts.get(fb_name)
        if acct is None or getattr(acct, "cloud", "115") != "115":
            logger.warning("[PlayProxy] 光鸭劫持配置的回退账号不存在或非 115: %s", fb_name)
            return None
        if not acct.available:
            logger.warning("[PlayProxy] 光鸭劫持 115 账号不可用: %s", fb_name)
            return None
        if not self._is_account_allowed_for_remote_ip(acct, client_ip):
            return None
        fmeta = acct.locate_file_fuzzy(rel_path)
        if not fmeta:
            logger.info("[PlayProxy] 光鸭劫持115未命中，回退光鸭原链路: %s", rel_path)
            return None
        pickcode = fmeta.get("pickcode")
        if not pickcode:
            logger.warning("[PlayProxy] 光鸭劫持命中但缺 pickcode: %s", fmeta.get("name"))
            return None
        norm_ip = _normalize_client_ip(client_ip)
        cache_key = f"url:{acct.name}:{pickcode}:{user_agent}:{norm_ip}" if norm_ip else f"url:{acct.name}:{pickcode}:{user_agent}"
        url = self._url_cache.get(cache_key)
        if not url:
            url = acct.get_download_url(pickcode, user_agent=user_agent)
            if url:
                ttl = int(self.config.get("url_cache_expire") or 1800)
                self._url_cache.set(cache_key, url, ttl)
        if url:
            logger.info("[PlayProxy] 光鸭劫持115出链: 账号=%s 文件=%s（%s 限速绕行）",
                        acct.name, fmeta["name"], gy_account.name)
            if meta is not None:
                meta["account"] = f"{acct.name}(115劫持)"
        return url

    def _resolve_guangya_url(self, account: "PlayAccountGuangya", rel_path: str, user_agent: str = ""):
        """返回 (url, from_cache, cache_key)。缓存命中的链接此前已通过限速探测，直接采信。"""
        if not account.available:
            logger.warning("[PlayProxy] 光鸭账号不可用: %s（%s）", account.name,
                           account._init_error or "未配置光鸭 Token")
            return None, False, None
        meta = account.locate_file(rel_path)
        if not meta:
            return None, False, None
        cache_key = f"urlgy:{account.name}:{meta['file_id']}"
        url = self._url_cache.get(cache_key)
        if url:
            logger.debug("[PlayProxy] 光鸭直链缓存命中: %s / %s", account.name, meta["name"])
            return url, True, cache_key
        url = account.get_download_url(meta["file_id"], user_agent=user_agent)
        if url:
            ttl = int(self.config.get("url_cache_expire") or 1800)
            self._url_cache.set(cache_key, url, ttl)
            logger.info("[PlayProxy] 出链成功: 账号=%s(光鸭) 文件=%s 缓存 %ds", account.name, meta["name"], ttl)
        return url, False, cache_key

    def _guangya_slow_marked(self, name: str) -> bool:
        return bool(self._url_cache.get(f"gyslow:{name}"))

    def _mark_guangya_slow(self, name: str, kbps, measured: str = ""):
        ttl = int(self.config.get("guangya_slow_cache_seconds") or 300)
        self._url_cache.set(f"gyslow:{name}", True, ttl)
        logger.warning("[PlayProxy] 光鸭账号 %s 判定限速（%s），%ds 内跳过", name, measured or "探测失败", ttl)

    def _probe_guangya_speed(self, url: str, user_agent: str = ""):
        """下载链接首段实测速度，返回 KB/s（浮点）；异常返回 None。

        只拉前 probe_bytes 字节即中断，代价约一次小文件下载。
        """
        try:
            probe_bytes = max(64 * 1024, int(self.config.get("guangya_speed_probe_bytes") or 524288))
            timeout = max(3, int(self.config.get("guangya_speed_probe_timeout") or 15))
        except (TypeError, ValueError):
            probe_bytes, timeout = 524288, 15
        headers = {"Range": f"bytes=0-{probe_bytes - 1}"}
        if user_agent:
            headers["User-Agent"] = user_agent
        try:
            start = time.monotonic()
            connect_timeout = min(5, timeout)
            with _http_get(url, headers=headers, stream=True, timeout=(connect_timeout, timeout),
                           proxies={"http": None, "https": None}) as resp:
                if resp.status_code not in (200, 206):
                    logger.warning("[PlayProxy] 光鸭限速探测 HTTP %s", resp.status_code)
                    return None
                got = 0
                for chunk in resp.iter_content(64 * 1024):
                    if not chunk:
                        continue
                    got += len(chunk)
                    if got >= probe_bytes or time.monotonic() - start > timeout:
                        break
            elapsed = time.monotonic() - start
            if got <= 0 or elapsed <= 0:
                return None
            kbps = got / 1024.0 / elapsed
            return round(kbps, 1)
        except Exception as exc:
            logger.warning("[PlayProxy] 光鸭限速探测异常: %s", exc)
            return None

    def _guangya_speed_ok(self, url: str, user_agent: str, name: str):
        """限速探测判定。探测开关关闭时直接通过；探测异常按通过处理（不误杀）。"""
        if not self.config.get("guangya_speed_probe_enabled"):
            return True
        kbps = self._probe_guangya_speed(url, user_agent)
        if kbps is None:
            logger.warning("[PlayProxy] 光鸭账号 %s 限速探测无结果，按通过处理", name)
            return True
        try:
            min_kbps = float(self.config.get("guangya_speed_probe_min_kbps") or 1024)
        except (TypeError, ValueError):
            min_kbps = 1024.0
        if kbps < min_kbps:
            self._mark_guangya_slow(name, kbps, measured=f"实测 {kbps:.0f} KB/s < 阈值 {min_kbps:.0f} KB/s")
            return False
        logger.info("[PlayProxy] 光鸭账号 %s 限速探测通过: %.0f KB/s", name, kbps)
        return True

    def _resolve_115_url(self, src_name, play_name, rel_path: str, user_agent: str = "",
                         out_meta: dict = None, thresholds=None, server_conf: dict = None,
                         client_ip: str = ""):
        src_list = _as_list(src_name)
        play_list = _as_list(play_name)

        # 只保留 115 账号（123 已在上层 dispatch 处理）
        src_candidates = []
        for name in src_list:
            if not name:
                continue
            acct = self._accounts.get(name)
            if acct is not None and getattr(acct, "cloud", "115") == "115":
                src_candidates.append(acct)

        if thresholds:
            # 优先级链：按序 + 并发阈值（异地 IP 叠加粘性与均衡），不随机
            return self._resolve_priority_select(
                src_candidates, thresholds, rel_path, user_agent, out_meta,
                server_conf=server_conf, client_ip=client_ip,
            )

        random.shuffle(src_candidates)
        if not src_candidates:
            logger.warning("[PlayProxy] 无可用 115 源账号: %s", src_list)
            return None

        play_candidates = []
        for name in play_list:
            if not name:
                continue
            p = self._accounts.get(name)
            if p is not None and getattr(p, "cloud", "115") == "115":
                play_candidates.append(p)
        random.shuffle(play_candidates)

        if not play_candidates:
            # 直出 / 随机选择（多源、无播放账号）：随机挑一个出链，缺文件自动秒传副本兜底
            return self._resolve_random_select(
                src_candidates, rel_path, user_agent, out_meta,
                client_ip=client_ip, server_conf=server_conf,
            )

        is_remote = self._is_remote_client_ip(client_ip)
        allow_src_fallback = not (is_remote and self._is_remote_primary_fallback_blocked())
        if is_remote:
            counts = self._account_concurrency(server_conf)
            ordered_plays = self._order_115_candidates_for_remote_ip(
                play_candidates, client_ip, server_conf=server_conf, counts=counts,
            )
        else:
            ordered_plays = list(play_candidates)

        for src in src_candidates:
            if not src.available:
                logger.warning("[PlayProxy] 源账号不可用: %s", src.name)
                continue
            meta = src.locate_file(rel_path)
            if not meta:
                logger.warning("[PlayProxy] %s 中未找到文件: %s", src.name, rel_path)
                continue
            url = self._emit_115_url(
                src, ordered_plays, meta, rel_path, user_agent, out_meta,
                client_ip=client_ip, allow_src_fallback=allow_src_fallback,
                require_play_account=True,
            )
            if url:
                return url
            if out_meta is not None and out_meta.get("remote_blocked"):
                return None
        return None

    def _resolve_random_select(self, candidates, rel_path: str, user_agent: str, out_meta,
                               client_ip: str = "", server_conf: dict = None):
        """随机选择（`=> 主号,小号` 等）：随机挑一个账号出链；缺文件时从有文件的账号秒传副本兜底。

        candidates 已随机打乱。单账号退化为普通直出（不秒传兜底）。
        异地公网 IP 在多号场景下优先遵循同 IP 粘性与最少异地 IP 均衡。
        """
        if not candidates:
            return None
        if len(candidates) == 1:
            src = candidates[0]
            if not src.available:
                logger.warning("[PlayProxy] 源账号不可用: %s", src.name)
                return None
            if not self._is_account_allowed_for_remote_ip(src, client_ip):
                if out_meta is not None:
                    out_meta["remote_blocked"] = True
                return None
            meta = src.locate_file(rel_path)
            if not meta:
                logger.warning("[PlayProxy] %s 中未找到文件: %s", src.name, rel_path)
                return None
            return self._emit_115_url(src, [], meta, rel_path, user_agent, out_meta, client_ip=client_ip)

        # 找一个有文件的账号作为秒传源：优先查上次在该顶层目录下命中的账号，避免每次先空扫无库小号
        top_dir = str(rel_path or "").strip("/").split("/", 1)[0].lower()
        hint_cache = getattr(self, "_priority_holder_hint", None)
        hint_key = (tuple(c.name for c in candidates), top_dir)
        hinted_name = hint_cache.get(hint_key) if hint_cache is not None else None
        if hinted_name:
            holder_probe_order = sorted(candidates, key=lambda c: 0 if c.name == hinted_name else 1)
        else:
            holder_probe_order = candidates

        holder = holder_meta = None
        for src in holder_probe_order:
            if not src.available:
                continue
            meta = src.locate_file(rel_path)
            if meta:
                holder, holder_meta = src, meta
                if hint_cache is not None:
                    hint_cache.set(hint_key, src.name, 1800)
                break
        if holder is None:
            logger.warning("[PlayProxy] 所有账号均未找到文件: %s", rel_path)
            return None

        is_remote = self._is_remote_client_ip(client_ip)
        if is_remote:
            counts = self._account_concurrency(server_conf)
            ordered = self._order_115_candidates_for_remote_ip(
                candidates, client_ip, server_conf=server_conf, counts=counts,
            )
            if not ordered:
                logger.warning("[PlayProxy] 异地 IP %s 所有候选 115 账号均被地域白名单/IP上限/熔断拦截: %s",
                               _normalize_client_ip(client_ip), rel_path)
                if out_meta is not None:
                    out_meta["remote_blocked"] = True
                return None
        else:
            ordered = [c for c in candidates if c.available]

        # 逐个尝试可用账号出链（缺文件则秒传兜底）
        for src in ordered:
            if not src.available:
                continue
            if src is holder:
                url = self._emit_115_url(holder, [], holder_meta, rel_path, user_agent, out_meta, client_ip=client_ip)
                if url:
                    return url
                continue
            meta = src.locate_file(rel_path)
            if meta:
                url = self._emit_115_url(src, [], meta, rel_path, user_agent, out_meta, client_ip=client_ip)
                if url:
                    return url
                continue
            # 该账号缺文件：从 holder 秒传副本后再出链
            logger.info("[PlayProxy] 随机选择秒传兜底: %s 缺文件，从 %s 秒传副本", src.name, holder.name)
            url = self._emit_115_url(holder, [src], holder_meta, rel_path, user_agent, out_meta, client_ip=client_ip)
            if url:
                return url
        if not self._is_account_allowed_for_remote_ip(holder, client_ip):
            if out_meta is not None:
                out_meta["remote_blocked"] = True
            return None
        return self._emit_115_url(holder, [], holder_meta, rel_path, user_agent, out_meta, client_ip=client_ip)

    def _resolve_priority_select(self, candidates, thresholds, rel_path: str, user_agent: str,
                                 out_meta, server_conf: dict = None, client_ip: str = ""):
        """优先级链（`=> 小号@5 > 大号@5 > 主号`）：按序选账号，并发超阈值跳过，缺文件秒传兜底。

        candidates / thresholds 平行有序（不随机）。并发数来自代理登记 + Emby Sessions 过滤。
        异地公网 IP 时，前排带阈值的小号按「同 IP 粘性 > 最少异地 IP > 并发最少 > 原序」调度，
        且在开启「异地禁止回退主号」时，小号全部满载/熔断/秒传失败不再回退尾部无阈值主号。
        """
        if not candidates:
            return None

        counts = self._account_concurrency(server_conf)

        # 找一个有文件的账号作为秒传源：优先查上次在该顶层目录下命中的账号，避免每次先空扫无库小号
        top_dir = str(rel_path or "").strip("/").split("/", 1)[0].lower()
        hint_cache = getattr(self, "_priority_holder_hint", None)
        hint_key = (tuple(c.name for c in candidates), top_dir)
        hinted_name = hint_cache.get(hint_key) if hint_cache is not None else None
        if hinted_name:
            holder_probe_order = sorted(candidates, key=lambda c: 0 if c.name == hinted_name else 1)
        else:
            holder_probe_order = candidates

        holder = holder_meta = None
        for src in holder_probe_order:
            if not src.available:
                continue
            meta = src.locate_file(rel_path)
            if meta:
                holder, holder_meta = src, meta
                if hint_cache is not None:
                    hint_cache.set(hint_key, src.name, 1800)
                break
        if holder is None:
            logger.warning("[PlayProxy] 所有账号均未找到文件: %s", rel_path)
            return None

        frontline_pairs = [(src, thr) for src, thr in zip(candidates, thresholds) if thr is not None]
        fallback_tier = [src for src, thr in zip(candidates, thresholds) if thr is None]
        is_remote = self._is_remote_client_ip(client_ip)
        block_primary = bool(is_remote and frontline_pairs and self._is_remote_primary_fallback_blocked())

        eligible_frontline = []
        for src, thr in frontline_pairs:
            if not src.available:
                continue
            if callable(getattr(src, "is_risk_cooled_down", None)) and src.is_risk_cooled_down():
                logger.info(
                    "[PlayProxy] 账号 %s 处于风控熔断期（剩余 %.0fs），跳过",
                    src.name, src.risk_cooldown_remaining(),
                )
                continue
            cur = counts.get(src.name, 0)
            if cur >= thr:
                logger.info("[PlayProxy] 账号 %s 并发 %d >= %d，跳过", src.name, cur, thr)
                continue
            eligible_frontline.append(src)

        if is_remote and eligible_frontline:
            ordered_frontline = self._order_115_candidates_for_remote_ip(
                eligible_frontline, client_ip, server_conf=server_conf,
                counts=counts, preserve_order_on_tie=True, strict_priority_order=True,
            )
        else:
            ordered_frontline = eligible_frontline

        # 优先尝试前排播放小号（秒传失败时先切下一小号，不立即回退主号）
        for src in ordered_frontline:
            if src is holder:
                url = self._emit_115_url(holder, [], holder_meta, rel_path, user_agent, out_meta, client_ip=client_ip)
                if url:
                    return url
                continue
            meta = src.locate_file(rel_path)
            if meta:
                url = self._emit_115_url(src, [], meta, rel_path, user_agent, out_meta, client_ip=client_ip)
                if url:
                    return url
                continue
            logger.info("[PlayProxy] 优先级链秒传兜底: %s 缺文件，从 %s 秒传副本", src.name, holder.name)
            url = self._emit_115_url(
                holder, [src], holder_meta, rel_path, user_agent, out_meta,
                client_ip=client_ip, allow_src_fallback=False, require_play_account=True,
            )
            if url:
                return url
            if out_meta is not None:
                out_meta.pop("remote_blocked", None)

        if block_primary:
            logger.warning(
                "[PlayProxy] 异地 IP %s 所有播放小号均满载/熔断/秒传失败，已禁止回退主号 302: %s",
                _normalize_client_ip(client_ip), rel_path,
            )
            if out_meta is not None:
                out_meta["remote_blocked"] = True
            return None

        # 内网/白名单或允许回退主号：尝试尾部无阈值兜底账号
        for src in fallback_tier:
            if not src.available:
                continue
            if is_remote and not self._is_account_allowed_for_remote_ip(src, client_ip):
                continue
            if src is holder:
                url = self._emit_115_url(holder, [], holder_meta, rel_path, user_agent, out_meta, client_ip=client_ip)
                if url:
                    return url
                continue
            meta = src.locate_file(rel_path)
            if meta:
                url = self._emit_115_url(src, [], meta, rel_path, user_agent, out_meta, client_ip=client_ip)
                if url:
                    return url
                continue
            logger.info("[PlayProxy] 优先级链秒传兜底: %s 缺文件，从 %s 秒传副本", src.name, holder.name)
            url = self._emit_115_url(holder, [src], holder_meta, rel_path, user_agent, out_meta, client_ip=client_ip)
            if url:
                return url
        # 全部超阈值且允许兜底：走有文件的账号（仍受地域白名单硬保护）
        if is_remote and not self._is_account_allowed_for_remote_ip(holder, client_ip):
            if out_meta is not None:
                out_meta["remote_blocked"] = True
            return None
        return self._emit_115_url(holder, [], holder_meta, rel_path, user_agent, out_meta, client_ip=client_ip)

    # ---------- 后台异步执行器 ----------
    def _run_async(self, fn, *args, **kwargs):
        """把非关键路径操作丢后台线程，不阻塞当前请求（如 302 起播）。

        后台执行器缺失（如测试直接 __new__ 构造、未走 __init__）或队列异常时，
        同步兜底执行，保证功能不丢。
        """
        q = getattr(self, "_bg_queue", None)
        if q is None:
            try:
                fn(*args, **kwargs)
            except Exception:
                logger.debug("[PlayProxy] 后台任务同步兜底失败", exc_info=True)
            return
        try:
            q.put((fn, args, kwargs))
        except Exception:
            try:
                fn(*args, **kwargs)
            except Exception:
                logger.debug("[PlayProxy] 后台任务同步兜底失败", exc_info=True)

    def _bg_worker(self):
        """后台单线程消费者：串行执行访问记录落盘、活跃登记落盘等非关键任务。"""
        while True:
            item = self._bg_queue.get()
            if item is None:
                break
            fn, args, kwargs = item
            try:
                fn(*args, **kwargs)
            except Exception:
                logger.debug("[PlayProxy] 后台任务执行异常", exc_info=True)

    def _flush_bg(self, timeout: float = 2.0):
        """关停前尽量消费完后台队列（超时放弃，避免卡关停）。"""
        try:
            self._bg_queue.put(None)
            self._bg_thread.join(timeout)
        except Exception:
            pass

    def _schedule_active_plays_save(self):
        """活跃登记落盘节流：1s 内多次登记只落盘一次，且放后台线程执行。

        无节流状态（测试直接 __new__ 构造）时直接同步落盘。
        """
        lock = getattr(self, "_active_plays_save_lock", None)
        if lock is None:
            self._save_active_plays()
            return
        now = time.monotonic()
        with lock:
            if now - self._last_active_plays_save < _ACTIVE_PLAYS_SAVE_INTERVAL:
                return
            self._last_active_plays_save = now
        self._run_async(self._save_active_plays)

    # ---------- 并发统计（账号并发阈值路由） ----------
    def register_active_play(self, device_id: str, item_id: str, account: str,
                             server_name: str, client_ip: str = ""):
        """登记一次出链：记录该设备/该 item 当前由哪个账号出链，用于并发计数与异地 IP 统计。

        只登记 115 账号（123 / HTTP 映射 / strm 直链不参与 115 并发路由）。
        内存更新同步（并发计数立即生效）；落盘节流 + 后台执行，不阻塞 302 起播。
        """
        if not item_id or not account:
            return
        acct = self._accounts.get(str(account))
        if acct is None or getattr(acct, "cloud", "115") != "115":
            return
        norm_ip = _normalize_client_ip(client_ip)
        key = (str(device_id or ""), str(item_id))
        rec = {"account": str(account), "server": str(server_name), "ts": time.time()}
        if norm_ip:
            rec["ip"] = norm_ip
        with self._active_plays_lock:
            self._active_plays[key] = rec
        if norm_ip:
            self._record_ip_sticky(norm_ip, str(account))
        self._schedule_active_plays_save()

    def _save_active_plays(self):
        """活跃播放登记落盘（快照，键序列化为 "device|item"）。"""
        try:
            with self._active_plays_lock:
                snapshot = {f"{d}|{i}": rec for (d, i), rec in self._active_plays.items()}
            _atomic_write_json(self._active_plays_file, snapshot)
        except Exception as exc:
            logger.debug("[PlayProxy] 保存活跃播放登记失败: %s", exc)

    def _load_active_plays(self):
        """启动时恢复活跃播放登记（跳过过期条目）。"""
        try:
            if not os.path.isfile(self._active_plays_file):
                return
            with open(self._active_plays_file, encoding="utf-8") as f:
                data = json.load(f) or {}
            now = time.time()
            for k, rec in data.items():
                if not isinstance(rec, dict) or rec.get("ts", 0) < now - _ACTIVE_PLAY_TTL:
                    continue
                d, _, i = str(k).partition("|")
                if d and i:
                    self._active_plays[(d, i)] = rec
        except Exception as exc:
            logger.debug("[PlayProxy] 加载活跃播放登记失败: %s", exc)

    def _get_emby_sessions(self, host: str, api_key: str):
        """拉 Emby /Sessions（10s 缓存 + 并发合并防惊群）；成功返回 list，失败返回 None。"""
        if not host or not api_key:
            return None
        host = host.rstrip("/")
        lock = getattr(self, "_sessions_lock", None)
        inflight = getattr(self, "_sessions_inflight", None)

        def _cached_valid():
            ent = self._sessions_cache.get(host)
            if not ent:
                return False, None
            ttl = _EMBY_SESSIONS_TTL if ent.get("sessions") is not None else min(3, _EMBY_SESSIONS_TTL)
            if time.time() - ent.get("ts", 0) < ttl:
                return True, ent.get("sessions")
            return False, None

        if lock is None or inflight is None:
            hit, val = _cached_valid()
            if hit:
                return val
            sessions = None
            try:
                resp = _http_get(f"{host}/emby/Sessions", params={"api_key": api_key}, timeout=6)
                if resp.status_code == 200:
                    sessions = resp.json() or []
            except Exception as exc:
                logger.debug("[PlayProxy] 拉 Emby Sessions 失败: %s", exc)
            self._sessions_cache[host] = {"ts": time.time(), "sessions": sessions}
            return sessions

        leader = False
        with lock:
            hit, val = _cached_valid()
            if hit:
                return val
            flight = inflight.get(host)
            if flight is None:
                flight = {"event": threading.Event(), "sessions": None}
                inflight[host] = flight
                leader = True
        if not leader:
            flight["event"].wait(timeout=8)
            return flight.get("sessions")

        sessions = None
        try:
            resp = _http_get(f"{host}/emby/Sessions", params={"api_key": api_key}, timeout=6)
            if resp.status_code == 200:
                sessions = resp.json() or []
        except Exception as exc:
            logger.debug("[PlayProxy] 拉 Emby Sessions 失败: %s", exc)
        finally:
            flight["sessions"] = sessions
            with lock:
                self._sessions_cache[host] = {"ts": time.time(), "sessions": sessions}
                if inflight.get(host) is flight:
                    inflight.pop(host, None)
            flight["event"].set()
        return sessions

    # 会话最后活动时间超过该值视为僵死（客户端被杀/电视关机没停播，Emby 会话会残留）
    _PLAYING_SESSION_STALE_SECONDS = 2 * 3600

    @staticmethod
    def _parse_emby_dt(value: str):
        """解析 Emby 的 ISO 时间（7 位小数的 UTC，如 2026-10-30T01:20:33.0000000Z）。"""
        from datetime import datetime, timezone
        raw = str(value or "").strip()
        if not raw:
            return None
        try:
            if raw.endswith("Z"):
                raw = raw[:-1] + "+00:00"
            # fromisoformat 最多接受 6 位小数，截掉第 7 位
            raw = re.sub(r"(\.\d{6})\d+", r"\1", raw)
            dt = datetime.fromisoformat(raw)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt
        except Exception:
            return None

    def playing_sessions(self) -> list:
        """Emby 当前正在播放的会话 [{item_id, user}]，用于访问记录「播放中」标记。

        过滤僵死会话：LastActivityDate 超过 2h 未动的会话不算在播
        （客户端被强杀/关机后 Emby 会话会长期残留，会把昨天看同一部片的历史记录误标「播放中」）。
        """
        srv = next((c for c in (self.config.get("emby_servers") or [])
                    if c.get("switch") and c.get("host") and c.get("api_key")), None)
        if not srv:
            return []
        sessions = self._get_emby_sessions(str(srv.get("host") or ""), str(srv.get("api_key") or ""))
        out = []
        if not sessions:
            return out
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc)
        for s in sessions:
            npi = s.get("NowPlayingItem") or {}
            item_id = str(npi.get("Id") or "")
            if not item_id:
                continue
            last = self._parse_emby_dt(s.get("LastActivityDate") or "")
            if last is not None and (now - last).total_seconds() > self._PLAYING_SESSION_STALE_SECONDS:
                continue
            out.append({"item_id": item_id, "user": str(s.get("UserName") or "")})
        return out

    def playing_item_ids(self) -> set:
        """当前正在播放的 item id 集合（含僵死会话过滤）。"""
        return {p["item_id"] for p in self.playing_sessions()}

    def _account_concurrency(self, server_conf: dict = None) -> dict:
        """统计各 115 账号当前活跃播放数（精确：代理登记出链 + Emby Sessions 过滤已停播会话）。

        返回 {账号名: 活跃数}。Emby 会话拉取失败时保守不清登记（返回当前计数近似）。
        匹配规则：优先 (device, item) 精确匹配（device 忽略大小写）；device 缺失/不一致时
        降级按 item 匹配（该 item 仍有任意会话在播即算活跃）。
        """
        host = api_key = ""
        if server_conf:
            host = str(server_conf.get("host") or "")
            api_key = str(server_conf.get("api_key") or "")
        sessions = self._get_emby_sessions(host, api_key)
        active_keys = None
        playing_items = None
        if sessions is not None:
            active_keys = set()
            for s in sessions:
                npi = s.get("NowPlayingItem") or {}
                if not npi.get("Id"):
                    continue
                active_keys.add((str(s.get("DeviceId") or "").lower(), str(npi.get("Id"))))
            playing_items = {it for (_d, it) in active_keys}

        dirty = False
        with self._active_plays_lock:
            if not self._active_plays:
                return {}
            now = time.time()
            stale = now - _ACTIVE_PLAY_TTL
            counts = {}
            for key, rec in list(self._active_plays.items()):
                if rec.get("ts", 0) < stale:
                    self._active_plays.pop(key, None)
                    dirty = True
                    continue
                if active_keys is not None:
                    exact = (key[0].lower(), key[1]) in active_keys
                    if not exact and key[1] not in playing_items:
                        # 会话已停播，移除
                        self._active_plays.pop(key, None)
                        dirty = True
                        continue
                acc = rec.get("account") or ""
                if acc:
                    counts[acc] = counts.get(acc, 0) + 1
        if dirty:
            self._schedule_active_plays_save()
        return counts

    def _emit_115_url(self, src, play_candidates, meta, rel_path: str, user_agent: str, out_meta,
                      client_ip: str = "", allow_src_fallback: bool = True,
                      require_play_account: bool = False):
        """由 src 定位到的文件出直链；若配置了播放账号则逐个秒传副本，成功即用副本出链。

        client_ip: 非空时纳入 115 直链缓存 key，防止不同地区客户端共用同一条签名直链。
        allow_src_fallback: False 时若播放小号全部不可用/秒传失败，禁止回退 src 主号出 302。
        require_play_account: True 表示原本配置了播放小号（即便候选在入口被过滤为空也不可回退主号）。
        """
        pickcode = meta.get("pickcode")
        account_for_url = src
        used_play_account = False
        norm_ip = _normalize_client_ip(client_ip)
        # 负缓存：测试用 __new__ 构造时无此字段，缺失则跳过冷却（等价旧行为）
        fail_cache = getattr(self, "_transfer_fail_cache", None)

        for play in play_candidates:
            if play is src or not play.available:
                continue
            if norm_ip and not self._is_account_allowed_for_remote_ip(play, norm_ip):
                continue
            if callable(getattr(play, "is_risk_cooled_down", None)) and play.is_risk_cooled_down():
                logger.info(
                    "[PlayProxy] %s 处于账号级风控熔断期（剩余 %.0fs），跳过秒传并优先回退其他账号: %s",
                    play.name, play.risk_cooldown_remaining(), rel_path,
                )
                continue
            fail_key = (play.name, rel_path.lower())
            if fail_cache is not None and fail_cache.get(fail_key):
                logger.info("[PlayProxy] %s 秒传冷却中，跳过（上次失败，%.0fs 内跳过重试）: %s",
                            play.name, _TRANSFER_FAIL_COOLDOWN_SECONDS, rel_path)
                continue
            # 跨号秒传播放：把资源秒传到播放账号
            logger.info("[PlayProxy] 跨号秒传播放: %s -> %s，文件 %s（%.1fMB）",
                        src.name, play.name, meta["name"], meta.get("size", 0) / 1024 / 1024)
            play_cid = play.ensure_play_copy_cid()
            if not play_cid:
                logger.warning("[PlayProxy] %s 播放目录不可用，尝试下一个播放账号", play.name)
                if fail_cache is not None:
                    fail_cache.set(fail_key, True, _TRANSFER_FAIL_COOLDOWN_SECONDS)
                continue
            copied = self._second_transfer_with_timeout(play, src, meta, play_cid)
            if copied:
                if fail_cache is not None:
                    fail_cache.delete(fail_key)
                pickcode = copied["pickcode"]
                account_for_url = play
                used_play_account = True
                copy_fid = str(copied.get("file_id") or "") or _pickcode_to_file_id(pickcode)
                if copy_fid:
                    self.registry.add(play.name, copy_fid, copied.get("name") or meta["name"])
                if copied.get("reused"):
                    logger.info("[PlayProxy] %s 播放目录已有副本，直接复用: %s", play.name, meta["name"])
                else:
                    logger.info("[PlayProxy] 秒传成功: %s 已复制到 %s 播放目录", meta["name"], play.name)
                break
            logger.warning("[PlayProxy] 跨号秒传失败 %s，尝试下一个播放账号", play.name)
            if fail_cache is not None:
                fail_cache.set(fail_key, True, _TRANSFER_FAIL_COOLDOWN_SECONDS)

        if (play_candidates or require_play_account) and not used_play_account and not allow_src_fallback:
            logger.warning(
                "[PlayProxy] 异地 IP %s 播放小号均不可用/秒传失败，已禁止回退主号 %s 302: %s",
                norm_ip or "-", src.name, rel_path,
            )
            if out_meta is not None:
                out_meta["remote_blocked"] = True
            return None

        if norm_ip and not self._is_account_allowed_for_remote_ip(account_for_url, norm_ip):
            if out_meta is not None:
                out_meta["remote_blocked"] = True
            return None

        if not pickcode:
            logger.warning("[PlayProxy] %s 文件缺少 pickcode，无法出直链: %s", src.name, rel_path)
            return None
        cache_key = (
            f"url:{account_for_url.name}:{pickcode}:{user_agent}:{norm_ip}"
            if norm_ip
            else f"url:{account_for_url.name}:{pickcode}:{user_agent}"
        )
        url = self._url_cache.get(cache_key)
        if url:
            logger.debug("[PlayProxy] 直链缓存命中: %s / %s", account_for_url.name, meta["name"])
            if out_meta is not None:
                out_meta["account"] = account_for_url.name
                if not out_meta.get("_is_prewarm"):
                    self._schedule_next_episode_prewarm(
                        src, play_candidates, rel_path, user_agent,
                        client_ip=norm_ip, allow_src_fallback=allow_src_fallback,
                        require_play_account=require_play_account,
                    )
            if norm_ip:
                self._record_ip_sticky(norm_ip, account_for_url.name)
            return url
        url = account_for_url.get_download_url(pickcode, user_agent=user_agent)
        if url:
            ttl = int(self.config.get("url_cache_expire") or 1800)
            self._url_cache.set(cache_key, url, ttl)
            logger.info("[PlayProxy] 出链成功: 账号=%s 文件=%s 缓存 %ds", account_for_url.name, meta["name"], ttl)
            if out_meta is not None:
                out_meta["account"] = account_for_url.name
            if norm_ip:
                self._record_ip_sticky(norm_ip, account_for_url.name)
        if url and out_meta is not None and not out_meta.get("_is_prewarm"):
            # 仅在真实播放路径（out_meta 非 None 且非预热任务）触发下一集后台预热，防止级联
            self._schedule_next_episode_prewarm(
                src, play_candidates, rel_path, user_agent,
                client_ip=norm_ip, allow_src_fallback=allow_src_fallback,
                require_play_account=require_play_account,
            )
        return url

    @staticmethod
    def _parse_episode_marker(filename: str):
        """从文件名提取 (季号或None, 集号)，无法识别返回 None。"""
        base = os.path.splitext(filename or "")[0]
        if not base:
            return None
        m = re.search(r"[Ss](\d{1,2})[Ee](\d{1,4})(?!\d)", base)
        if m:
            return (int(m.group(1)), int(m.group(2)))
        m = re.search(r"(?<![A-Za-z0-9])[Ee][Pp]?(\d{1,4})(?!\d)", base)
        if m:
            return (None, int(m.group(1)))
        m = re.search(r"第\s*(\d{1,4})\s*[集话話]", base)
        if m:
            return (None, int(m.group(1)))
        return None

    @classmethod
    def _find_next_episode_filename(cls, current_name: str, sibling_names: list):
        """在同目录视频文件名列表中找当前集的下一集（ep+1，同季优先）。"""
        cur = cls._parse_episode_marker(current_name)
        if not cur or not sibling_names:
            return None
        cur_season, cur_ep = cur
        target_ep = cur_ep + 1
        cur_l = (current_name or "").lower()
        fallback = None
        for cand in sibling_names:
            if not cand or cand.lower() == cur_l:
                continue
            parsed = cls._parse_episode_marker(cand)
            if not parsed:
                continue
            cand_season, cand_ep = parsed
            if cand_ep != target_ep:
                continue
            if cur_season is not None and cand_season is not None:
                if cand_season == cur_season:
                    return cand
                continue
            if fallback is None:
                fallback = cand
        return fallback

    def _schedule_next_episode_prewarm(self, src, play_candidates, rel_path: str, user_agent: str,
                                       client_ip: str = "", allow_src_fallback: bool = True,
                                       require_play_account: bool = False):
        """播放 S01E01 返回 302 后，经延迟与频控护栏后后台异步预热同目录下一集。"""
        cfg = getattr(self, "config", None) or {}
        if not cfg.get("prewarm_next_episode", _PREWARM_NEXT_EPISODE_DEFAULT):
            return
        if not rel_path or not getattr(src, "available", False):
            return
        # 账号处于风控冷却期时暂停预热，避免雪上加霜
        if callable(getattr(src, "is_risk_cooled_down", None)) and src.is_risk_cooled_down():
            return
        play_snapshot = [
            p for p in (play_candidates or [])
            if not (callable(getattr(p, "is_risk_cooled_down", None)) and p.is_risk_cooled_down())
        ]
        if play_candidates and not play_snapshot:
            return
        dir_videos_cache = getattr(src, "_dir_videos_cache", None)
        if dir_videos_cache is None:
            return
        parts = rel_path.strip("/").split("/")
        if not parts:
            return
        parent = "/".join(parts[:-1])
        parent_l = parent.lower()
        siblings = dir_videos_cache.get(parent_l)
        if not siblings or len(siblings) < 2:
            return
        next_name = self._find_next_episode_filename(parts[-1], siblings)
        if not next_name:
            return
        next_rel_path = f"{parent}/{next_name}" if parent else next_name
        norm_ip = _normalize_client_ip(client_ip)
        prewarm_cache = getattr(self, "_prewarm_cache", None)
        prewarm_key = (
            src.name,
            tuple(p.name for p in play_snapshot),
            next_rel_path.lower(),
            user_agent or "",
            norm_ip,
        )
        if prewarm_cache is not None:
            if prewarm_cache.get(prewarm_key):
                return
        # 每账号每分钟预热限流，防止快速划集/试播放大 115 API 请求
        rate_lock = getattr(self, "_prewarm_rate_lock", None)
        rate_map = getattr(self, "_prewarm_timestamps", None)
        if rate_lock is not None and rate_map is not None:
            now_m = time.monotonic()
            with rate_lock:
                recent = [t for t in (rate_map.get(src.name) or []) if now_m - t < 60.0]
                if len(recent) >= _PREWARM_MAX_PER_ACCOUNT_PER_MIN:
                    logger.debug("[PlayProxy] %s 下一集预热触发每分钟限频（%d/min），跳过: %s",
                                 src.name, _PREWARM_MAX_PER_ACCOUNT_PER_MIN, next_name)
                    return
                recent.append(now_m)
                rate_map[src.name] = recent
        if prewarm_cache is not None:
            prewarm_cache.set(prewarm_key, True, _PREWARM_TTL_SECONDS)

        raw_delay = cfg.get("prewarm_delay_seconds", _PREWARM_DELAY_SECONDS)
        try:
            delay = max(0.0, float(raw_delay))
        except (TypeError, ValueError):
            delay = _PREWARM_DELAY_SECONDS
        if delay <= 0:
            self._run_async(
                self._prewarm_next_episode_worker, src, play_snapshot, next_rel_path, user_agent,
                norm_ip, allow_src_fallback, require_play_account,
            )
        else:
            def _fire():
                stop_ev = getattr(self, "_stop_event", None)
                if stop_ev is not None and stop_ev.is_set():
                    return
                self._run_async(
                    self._prewarm_next_episode_worker, src, play_snapshot, next_rel_path, user_agent,
                    norm_ip, allow_src_fallback, require_play_account,
                )
            timer = threading.Timer(delay, _fire)
            timer.daemon = True
            timer.name = "play-proxy-prewarm-timer"
            timer.start()

    def _prewarm_next_episode_worker(self, src, play_candidates, next_rel_path: str, user_agent: str,
                                     client_ip: str = "", allow_src_fallback: bool = True,
                                     require_play_account: bool = False):
        stop_ev = getattr(self, "_stop_event", None)
        if stop_ev is not None and stop_ev.is_set():
            return
        if callable(getattr(src, "is_risk_cooled_down", None)) and src.is_risk_cooled_down():
            return
        healthy_plays = [
            p for p in (play_candidates or [])
            if not (callable(getattr(p, "is_risk_cooled_down", None)) and p.is_risk_cooled_down())
        ]
        if play_candidates and not healthy_plays:
            return
        try:
            next_meta = src.locate_file(next_rel_path)
            if not next_meta:
                return
            url = self._emit_115_url(
                src, healthy_plays, next_meta, next_rel_path, user_agent, None,
                client_ip=client_ip, allow_src_fallback=allow_src_fallback,
                require_play_account=require_play_account,
            )
            if url:
                logger.info("[PlayProxy] 下一集后台预热完成: %s -> %s", src.name, next_meta.get("name"))
        except Exception as exc:
            logger.debug("[PlayProxy] 下一集后台预热跳过(%s): %s", next_rel_path, exc)

    def _check_client_burst(self, actor_key: str, item_id: str, server_name: str = "") -> bool:
        """检测单 IP/单用户 5 分钟内高频请求大量不同影片，仅写风控告警日志，不拦截正常观影。"""
        actor = str(actor_key or "").strip()
        item = str(item_id or "").strip()
        if not actor or not item:
            return False
        lock = getattr(self, "_client_burst_lock", None)
        store = getattr(self, "_client_cold_items", None)
        warned = getattr(self, "_client_burst_warned", None)
        if lock is None or store is None or warned is None:
            return False
        now = time.monotonic()
        with lock:
            # 长期运行时淘汰已过期的客户端键，避免 _client_cold_items / _client_burst_warned 无限增长
            if len(store) > 512:
                stale_actors = [
                    k for k, vals in store.items()
                    if not vals or (now - float(vals[-1][0])) > _CLIENT_BURST_WINDOW_SECONDS
                ]
                for k in stale_actors:
                    store.pop(k, None)
                    warned.pop(k, None)
            entries = [(ts, it) for ts, it in (store.get(actor) or []) if now - ts <= _CLIENT_BURST_WINDOW_SECONDS]
            entries.append((now, item))
            # 防止单客户端异常刷爆内存
            if len(entries) > 500:
                entries = entries[-500:]
            store[actor] = entries
            unique_items = {it for _, it in entries}
            if len(unique_items) < _CLIENT_BURST_WARN_ITEMS:
                return False
            last_warn = warned.get(actor)
            if last_warn is not None and (now - float(last_warn)) < _CLIENT_BURST_WINDOW_SECONDS:
                return False
            warned[actor] = now
            count_unique = len(unique_items)
        logger.warning(
            "[PlayProxy][风控告警] 客户端 %s 在 %ds 内请求了 %d 部不同影片（入口=%s），疑似异常刷流或账号共享",
            actor, _CLIENT_BURST_WINDOW_SECONDS, count_unique, server_name or "-",
        )
        return True

    def _second_transfer_with_timeout(self, play, src, meta, play_cid):
        """带总超时预算的跨号秒传：超时未返回即放弃、交由上层回退主号直链。

        115 秒传偶发限流/风控时表现为「拖慢但不报错」（upload_init / sign_check 二次校验的
        Range 读源文件等环节慢而不超时），单次 API 超时（30s）兜不住整体时长，导致首播被卡数分钟。
        这里用后台线程执行秒传并 join 一个较短的预算：预算内返回则正常用副本出链；超时则主线程
        立即返回 None（回退主号直链起播），后台线程继续跑完秒传，副本落盘供下次复用（幂等无害）。
        """
        result = {}
        done = threading.Event()

        def _run():
            try:
                result["copied"] = play.second_transfer_from(src, meta, play_cid)
            except Exception as exc:
                logger.warning("[PlayProxy] 秒传异常: %s -> %s（%s）", src.name, play.name, exc)
                result["copied"] = None
            finally:
                done.set()

        t = threading.Thread(target=_run, name="second-transfer", daemon=True)
        t.start()
        if not done.wait(timeout=_SECOND_TRANSFER_TIMEOUT_SECONDS):
            logger.warning(
                "[PlayProxy] 秒传超时（>%ds）未返回，回退主号直链: %s -> %s，文件 %s",
                _SECOND_TRANSFER_TIMEOUT_SECONDS, src.name, play.name, meta.get("name"),
            )
            if callable(getattr(play, "mark_risk_event", None)):
                play.mark_risk_event(f"跨号秒传超时(>{_SECOND_TRANSFER_TIMEOUT_SECONDS}s)", severe=False)
            return None
        return result.get("copied")

    # ---------- 代理端口 ----------
    def start_servers(self):
        for conf in self.config.get("emby_servers") or []:
            if not conf.get("switch"):
                continue
            port = int(conf.get("proxy_port") or 0)
            if not port or port in self._servers:
                continue
            manager = self

            class Handler(_EmbyProxyRequestHandler):
                proxy_manager = manager
                server_conf = conf

            try:
                httpd = _PlayProxyHTTPServer(("0.0.0.0", port), Handler)
            except OSError as exc:
                logger.error("[PlayProxy] 端口 %s 启动失败: %s", port, exc)
                continue
            thread = threading.Thread(target=httpd.serve_forever, name=f"play-proxy-{port}", daemon=True)
            thread.start()
            self._servers[port] = (httpd, thread)
            logger.info("[PlayProxy] Emby 入口「%s」代理已启动: 0.0.0.0:%s -> %s",
                        conf.get("name") or port, port, conf.get("host"))

    def stop_servers(self):
        for port, (httpd, thread) in list(self._servers.items()):
            try:
                httpd.shutdown()
                httpd.server_close()
            except Exception:
                pass
        self._servers.clear()

    # ---------- 副本定时清理 ----------
    def ensure_scheduler(self):
        if self._scheduler_thread and self._scheduler_thread.is_alive():
            return
        self._stop_event.clear()
        self._scheduler_thread = threading.Thread(target=self._scheduler_loop, name="play-proxy-cleaner", daemon=True)
        self._scheduler_thread.start()

    def _scheduler_loop(self):
        while not self._stop_event.wait(30):
            now = time.localtime()
            today = time.strftime("%Y-%m-%d", now)
            for name, account in list(self._accounts.items()):
                # 仅 115 账号具备 auto_delete 等清理属性；123/光鸭等账号跳过
                if not getattr(account, "auto_delete", False) or not account.available:
                    continue
                if (now.tm_hour, now.tm_min) < (account.auto_delete_hour, account.auto_delete_minute):
                    continue
                if self._last_clean_mark.get(name) == today:
                    continue
                self._last_clean_mark[name] = today
                try:
                    self.clean_play_copies(account, include_recent=False, scan_dir=True)
                except Exception as exc:
                    logger.warning("[PlayProxy] 清理 %s 播放副本失败: %s", name, exc)

    def clean_play_copies(self, account: PlayAccount115, include_recent: bool = True, scan_dir: bool = True) -> dict:
        """清理指定 115 账号的播放副本：合并登记表 + 专用副本目录实际扫描，确保无历史孤儿残留。

        include_recent=False（定时清理用）：跳过近 15 分钟内刚秒传落盘的文件，避免影响刚起播用户。
        include_recent=True（手动清理用）：立即全量清空副本目录与登记表。
        """
        records = self.registry.take_account_records(account.name)
        now_ts = time.time()
        protect_sec = 0 if include_recent else max(0, int(_CLEAN_RECENT_PROTECT_SECONDS))

        to_delete = []
        seen_ids = set()
        skipped_recent = 0

        # 1) 登记表记录
        for r in records:
            fid = str(r.get("file_id") or "").strip()
            if not fid or fid == "0" or fid in seen_ids:
                continue
            if protect_sec > 0:
                added_ts = _parse_item_mtime_epoch(r.get("added_at"))
                if added_ts > 0 and (now_ts - added_ts) < protect_sec:
                    skipped_recent += 1
                    self.registry.add(account.name, fid, r.get("name") or "")
                    seen_ids.add(fid)
                    continue
            seen_ids.add(fid)
            to_delete.append({"file_id": fid, "name": r.get("name") or ""})

        # 2) 兜底扫描专用播放副本目录（清理历史漏登/超时后台秒传残留）
        dir_scanned = 0
        if scan_dir and callable(getattr(account, "list_play_copy_items", None)):
            try:
                dir_items = account.list_play_copy_items() or []
            except Exception as exc:
                logger.warning("[PlayProxy] 扫描 %s 播放目录异常（仅清理已登记记录）: %s", account.name, exc)
                dir_items = []
            dir_scanned = len(dir_items)
            for item in dir_items:
                fid = str(item.get("file_id") or "").strip()
                if not fid or fid == "0" or fid in seen_ids:
                    continue
                if protect_sec > 0:
                    mtime_ts = _parse_item_mtime_epoch(item.get("mtime"))
                    if mtime_ts > 0 and (now_ts - mtime_ts) < protect_sec:
                        skipped_recent += 1
                        self.registry.add(account.name, fid, item.get("name") or "")
                        seen_ids.add(fid)
                        continue
                seen_ids.add(fid)
                to_delete.append({"file_id": fid, "name": item.get("name") or ""})

        dir_label = getattr(account, "play_copy_dir", "") or "RediaPlay"
        if not to_delete:
            if dir_scanned or skipped_recent:
                logger.info(
                    "[PlayProxy] 清理检查 %s 播放目录(%s)：无待删副本（目录文件 %d，跳过近期保护 %d）",
                    account.name, dir_label, dir_scanned, skipped_recent,
                )
            return {"deleted": 0, "skipped_recent": skipped_recent, "dir": dir_label}

        deleted = 0
        if account.client:
            batch_size = max(1, int(_CLEAN_BATCH_SIZE))
            sleep_sec = max(0.0, float(_CLEAN_BATCH_SLEEP_SECONDS))
            total_batches = (len(to_delete) + batch_size - 1) // batch_size
            for batch_idx in range(total_batches):
                batch = to_delete[batch_idx * batch_size : (batch_idx + 1) * batch_size]
                batch_ids = [r["file_id"] for r in batch]
                resp = account.client.delete_items(batch_ids)
                if resp.get("success"):
                    deleted += len(batch_ids)
                    copy_cache = getattr(account, "_play_copy_cache", None)
                    if copy_cache is not None:
                        copy_cache.clear()
                    synced_cache = getattr(account, "_play_copy_dir_synced", None)
                    if synced_cache is not None:
                        synced_cache.clear()
                else:
                    # 删失败：把本批及剩余未处理批次重新登记回去，避免丢失清理记录
                    for r in to_delete[batch_idx * batch_size:]:
                        self.registry.add(account.name, r.get("file_id") or "", r.get("name") or "")
                    logger.warning("[PlayProxy] 删除 %s 播放副本失败（第 %d/%d 批）: %s",
                                   account.name, batch_idx + 1, total_batches, resp.get("message"))
                    break
                if batch_idx + 1 < total_batches and sleep_sec > 0:
                    stop_ev = getattr(self, "_stop_event", None)
                    if stop_ev is not None:
                        if stop_ev.wait(timeout=sleep_sec):
                            for r in to_delete[(batch_idx + 1) * batch_size:]:
                                self.registry.add(account.name, r.get("file_id") or "", r.get("name") or "")
                            break
                    else:
                        time.sleep(sleep_sec)
            if deleted:
                logger.info(
                    "[PlayProxy] 已分批清理 %s 播放目录(%s)的 %d 个副本（共 %d 批，跳过近期保护 %d）",
                    account.name, dir_label, deleted, total_batches, skipped_recent,
                )
        return {"deleted": deleted, "skipped_recent": skipped_recent, "dir": dir_label}

    def shutdown(self):
        self._stop_event.set()
        self.stop_servers()
        # 关停前补一次活跃登记落盘（兜底节流吞掉的最后一次），并尽量消费后台队列
        try:
            self._save_active_plays()
        except Exception as exc:
            logger.warning("[PlayProxy] 关停前保存活跃播放登记失败: %s", exc)
        self._flush_bg()


_EMBY_IMAGE_PATH_RE = re.compile(r"/(?:emby/)?(?:items|users|genres|studios|persons|artists|musicgenres)/[^/]+/images/", re.IGNORECASE)
_IMAGE_CACHE_TAGGED_VALUE = "public, max-age=604800, immutable"
_IMAGE_CACHE_UNTAGGED_VALUE = "public, max-age=3600"


def _apply_emby_image_cache_headers(method: str, full_path: str, status_code: int, out_headers: list) -> list:
    """为 Emby 海报/图片响应补充明确的 max-age，避免移动端跨网反复发 304 校验导致空白慢加载。

    - 带 tag= 内容哈希的图片天然不可变：补 public, max-age=604800, immutable（7 天），换图时 tag 变化自动刷新。
    - 不带 tag= 的图片：补 public, max-age=3600（1 小时），翻页复用同时不影响换图。
    - 若上游已明确带 max-age / no-store / no-cache / private，则尊重原响应头不覆盖。
    """
    if (method or "").upper() not in ("GET", "HEAD") or int(status_code or 0) != 200:
        return out_headers
    path_only, _, query_str = str(full_path or "").partition("?")
    if not _EMBY_IMAGE_PATH_RE.search(path_only):
        return out_headers

    existing_cc = ""
    for k, v in out_headers:
        if k.lower() == "cache-control":
            existing_cc = str(v or "")
            break
    cc_low = existing_cc.lower()
    if any(tok in cc_low for tok in ("max-age", "no-store", "no-cache", "private")):
        return out_headers

    has_tag = False
    if query_str:
        from urllib.parse import parse_qs as _parse_qs
        qs = _parse_qs(query_str, keep_blank_values=False)
        has_tag = bool(qs.get("tag") or qs.get("Tag"))

    target_cc = _IMAGE_CACHE_TAGGED_VALUE if has_tag else _IMAGE_CACHE_UNTAGGED_VALUE
    updated = []
    replaced = False
    for k, v in out_headers:
        if k.lower() == "cache-control":
            updated.append(("Cache-Control", target_cc))
            replaced = True
        else:
            updated.append((k, v))
    if not replaced:
        updated.append(("Cache-Control", target_cc))
    return updated


def _rewrite_location(location: str, upstream_host: str, public_base: str) -> str:
    """把上游 Emby 返回的 Location 重写到外部可见地址。

    - 绝对地址指向上游 host → 换成 public_base + 原路径
    - 相对地址（/开头）→ 拼上 public_base（子路径挂载模式下保住 /playproxy/<入口> 前缀）
    """
    if not location:
        return location
    if upstream_host and location.startswith(upstream_host):
        rest = location[len(upstream_host):]
        return (public_base or "") + rest
    if location.startswith("/"):
        return (public_base or "") + location
    return location


# HTTP reverse-proxy server, request handler, local range streaming, and log reader.
# (extracted to app/services/play_proxy_http.py; re-exported here for compatibility).
from app.services.play_proxy_http import (
    _MIME_BY_EXT,
    _stream_file_result,
    handle_emby_request,
    _PlayProxyHTTPServer,
    _EmbyProxyRequestHandler,
    read_recent_logs,
    log_file_cache_key,
)



# ---------- 单例 ----------
_manager = None
_manager_lock = threading.Lock()


def get_manager() -> PlayProxyManager:
    global _manager
    with _manager_lock:
        if _manager is None:
            _manager = PlayProxyManager()
        return _manager


def _compute_proxy_state(
    enabled: bool,
    servers_ok: int,
    servers_total: int,
    accounts_ok: int,
    accounts_total: int,
    accounts_cooldown: int,
) -> tuple[str, str]:
    if not enabled:
        return "未启用", "warning"
    if servers_total == 0 and accounts_total == 0:
        return "待配置", "warning"
    if servers_ok == servers_total and accounts_ok == accounts_total:
        if accounts_cooldown > 0:
            return "冷却中", "warning"
        return "运行中", "ok"
    if servers_ok > 0 or accounts_ok > 0:
        return "部分降级", "warning"
    return "服务异常", "danger"


def get_dashboard_summary(config_block: dict | None = None) -> dict:
    """获取首页 302 播放代理摘要；全局管理器未启动时不实例化线程，纯内存构造。"""
    if _manager is not None:
        return _manager.dashboard_summary()

    if isinstance(config_block, dict):
        cfg = dict(DEFAULT_PLAYBACK_PROXY_CONFIG)
        cfg.update(config_block)
    else:
        cfg = load_playback_config()

    enabled = bool(cfg.get("enabled"))
    servers = []
    servers_ok = 0
    for conf in cfg.get("emby_servers") or []:
        if not isinstance(conf, dict):
            continue
        name = str(conf.get("name") or "")
        try:
            port = int(conf.get("proxy_port") or 0)
        except (TypeError, ValueError):
            port = 0
        switch = bool(conf.get("switch"))
        ok = bool(enabled and (False if port else switch))
        if ok:
            servers_ok += 1
        servers.append({
            "name": name,
            "proxy_port": port,
            "mounted_path": f"/playproxy/{name}",
            "switch": switch,
            "running": False,
            "ok": ok,
        })

    accounts = []
    accounts_ok = 0
    for conf in cfg.get("accounts_115") or []:
        if not isinstance(conf, dict):
            continue
        name = str(conf.get("name") or "").strip()
        if not name:
            continue
        avail = bool(str(conf.get("cookie") or "").strip())
        if avail:
            accounts_ok += 1
        accounts.append({
            "name": name,
            "cloud": "115",
            "configured": avail,
            "available": avail,
            "init_error": "" if avail else "未配置 Cookie",
            "risk_cooldown_remaining": 0.0,
            "risk_reason": "",
            "active_plays": 0,
            "active_remote_ips": 0,
        })
    for conf in cfg.get("accounts_123") or []:
        if not isinstance(conf, dict):
            continue
        name = str(conf.get("name") or "").strip()
        if not name:
            continue
        avail = bool(
            (str(conf.get("username") or "").strip() and str(conf.get("password") or ""))
            or (str(conf.get("client_id") or "").strip() and str(conf.get("client_secret") or ""))
        )
        if avail:
            accounts_ok += 1
        accounts.append({
            "name": name,
            "cloud": "123",
            "configured": avail,
            "available": avail,
            "init_error": "" if avail else "未配置账号凭据",
            "risk_cooldown_remaining": 0.0,
            "risk_reason": "",
            "active_plays": 0,
            "active_remote_ips": 0,
        })
    for conf in cfg.get("accounts_guangya") or []:
        if not isinstance(conf, dict):
            continue
        name = str(conf.get("name") or "").strip()
        if not name:
            continue
        avail = bool(
            str(conf.get("access_token") or "").strip()
            or str(conf.get("refresh_token") or "").strip()
        )
        if avail:
            accounts_ok += 1
        accounts.append({
            "name": name,
            "cloud": "guangya",
            "configured": avail,
            "available": avail,
            "init_error": "" if avail else "未配置光鸭 Token",
            "risk_cooldown_remaining": 0.0,
            "risk_reason": "",
            "active_plays": 0,
            "active_remote_ips": 0,
        })

    servers_total = len(servers)
    accounts_total = len(accounts)
    state_label, state_tone = _compute_proxy_state(
        enabled, servers_ok, servers_total, accounts_ok, accounts_total, 0
    )
    return {
        "enabled": enabled,
        "state_label": state_label,
        "state_tone": state_tone,
        "servers": servers,
        "servers_ok": servers_ok,
        "servers_total": servers_total,
        "accounts": accounts,
        "accounts_ok": accounts_ok,
        "accounts_total": accounts_total,
        "accounts_cooldown": 0,
        "active_plays": 0,
        "cache_alive": 0,
        "cache_entries": 0,
        "play_copies_count": 0,
        "redirect_24h": 0,
        "blocked_24h": 0,
        "other_24h": 0,
        "total_24h": 0,
        "last_access": None,
    }


def start_if_enabled():
    manager = get_manager()
    manager.reload()
    return manager
