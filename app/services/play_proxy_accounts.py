"""Play proxy cloud account clients (115/123/Guangya), caches, copy registry, Emby client, and access log.

Extracted from ``app/play_proxy.py`` while preserving full symbol compatibility via
re-exports in ``app/play_proxy.py``.
"""

from __future__ import annotations

import json
import os
import random
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, urlsplit


def _pp():
    mod = sys.modules.get("app.play_proxy")
    if mod is None:
        import app.play_proxy as mod
    return mod


class _TTLCache:
    def __init__(self, max_items: int = 2048):
        self._data = {}
        self._lock = threading.Lock()
        self._max_items = max(1, int(max_items or 2048))

    def get(self, key):
        with self._lock:
            hit = self._data.get(key)
            if not hit:
                return None
            value, expire_at = hit
            if expire_at < _pp().time.monotonic():
                self._data.pop(key, None)
                return None
            return value

    def delete(self, key):
        with self._lock:
            self._data.pop(key, None)

    def set(self, key, value, ttl):
        now = _pp().time.monotonic()
        with self._lock:
            self._data.pop(key, None)
            self._data[key] = (value, now + max(1, int(ttl)))
            if len(self._data) > self._max_items:
                expired = [k for k, (_, exp) in self._data.items() if exp < now]
                for k in expired:
                    self._data.pop(k, None)
                while len(self._data) > self._max_items:
                    self._data.pop(next(iter(self._data)))

    def items(self):
        now = _pp().time.monotonic()
        with self._lock:
            expired = [k for k, (_, exp) in self._data.items() if exp < now]
            for k in expired:
                self._data.pop(k, None)
            return [(k, v) for k, (v, _) in self._data.items()]

    def clear(self):
        with self._lock:
            self._data.clear()

    def stats(self):
        with self._lock:
            now = _pp().time.monotonic()
            alive = sum(1 for _, exp in self._data.values() if exp >= now)
            return {"entries": len(self._data), "alive": alive}


class _DirCidStore:
    """115 目录路径 -> cid 映射的磁盘持久化（按播放账号分组）。

    结构: {"<account>": {"<dir_lower>": {"cid": "...", "exp": <wall-clock 过期时间>}}}
    容器重启后冷启动直接从磁盘回填内存缓存，省去逐级列目录的 115 API 调用。
    """

    def __init__(self, path: str = _pp().PLAY_DIR_CID_FILE):
        self.path = path
        self._lock = threading.Lock()
        self._data = self._load()

    def _load(self):
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _save_locked(self):
        _pp()._atomic_write_json(self.path, self._data, indent=2)

    def get(self, account: str, dir_lower: str):
        """返回 (cid, 剩余秒数)；不存在或已过期返回 None。"""
        key = str(dir_lower or "").strip("/").lower()
        with self._lock:
            ent = (self._data.get(account) or {}).get(key)
            if not ent:
                return None
            remain = float(ent.get("exp") or 0) - _pp().time.time()
            if remain <= 0:
                return None
            cid = str(ent.get("cid") or "")
            return (cid, remain) if cid else None

    def load_account(self, account: str):
        """返回 {dir_lower: (cid, 剩余秒数)}，跳过并清理过期条目。"""
        now = _pp().time.time()
        out = {}
        with self._lock:
            entries = self._data.get(account) or {}
            stale = []
            for k, ent in entries.items():
                remain = float(ent.get("exp") or 0) - now
                cid = str(ent.get("cid") or "")
                if remain > 0 and cid:
                    out[str(k or "").strip("/").lower()] = (cid, remain)
                else:
                    stale.append(k)
            if stale:
                for k in stale:
                    entries.pop(k, None)
                try:
                    self._save_locked()
                except Exception as exc:
                    _pp().logger.warning("[PlayProxy] 目录 cid 缓存清理落盘失败: %s", exc)
        return out

    def set(self, account: str, dir_lower: str, cid: str, ttl: int = _pp()._DIR_CID_PERSIST_TTL):
        key = str(dir_lower or "").strip("/").lower()
        with self._lock:
            self._data.setdefault(account, {})[key] = {
                "cid": str(cid), "exp": _pp().time.time() + max(60, int(ttl)),
            }
            try:
                self._save_locked()
            except Exception as exc:
                _pp().logger.warning("[PlayProxy] 目录 cid 缓存落盘失败: %s", exc)

    def delete(self, account: str, dir_lower: str):
        key = str(dir_lower or "").strip("/").lower()
        with self._lock:
            entries = self._data.get(account)
            if not entries or key not in entries:
                return
            entries.pop(key, None)
            try:
                self._save_locked()
            except Exception as exc:
                _pp().logger.warning("[PlayProxy] 目录 cid 缓存落盘失败: %s", exc)


class PlayAccount115:
    """一个独立的 115 播放账号（cookie 在播放版块内单独配置）。"""

    def __init__(self, name: str, conf: dict, dir_store=None):
        self.name = name
        self.cookie = str(conf.get("cookie") or "").strip()
        self.safe_code = str(conf.get("safe_code") or "").strip()
        self.auto_delete = bool(conf.get("auto_delete", True))
        self.auto_delete_hour = int(conf.get("auto_delete_hour", 3))
        self.auto_delete_minute = int(conf.get("auto_delete_minute", 30))
        self.play_copy_dir = str(conf.get("play_copy_dir") or "RediaPlay").strip().strip("/") or "RediaPlay"
        self.allowed_regions = str(conf.get("allowed_regions") or "").strip()
        self._allowed_region_tokens = _pp()._parse_allowed_regions(self.allowed_regions)
        self.client = _pp().Client115(self.cookie) if self.cookie else None
        self._dir_cid_cache = _pp()._TTLCache()     # 目录路径 -> cid
        self._file_meta_cache = _pp()._TTLCache()   # 文件相对路径 -> meta
        self._dir_videos_cache = _pp()._TTLCache()  # 目录路径 -> [视频文件名...]（下一集预热用）
        self._play_copy_cache = _pp()._TTLCache()   # (play_cid, name_l, size) -> 副本 meta
        self._play_copy_dir_synced = _pp()._TTLCache()  # play_cid -> True（近期已全量扫描过播放副本目录）
        self._dir_store = dir_store           # _DirCidStore 或 None（测试构造时无持久化）
        # 账号级风控熔断器状态
        self._risk_lock = threading.Lock()
        self._risk_cooldown_until = 0.0
        self._risk_strikes = 0
        self._risk_soft_strikes = 0
        self._risk_reason = ""
        self._risk_last_event_mono = 0.0
        # 单账号 API 温和节流锁
        self._pace_lock = threading.Lock()
        self._last_api_mono = 0.0
        self._load_persisted_dir_cache()

    def _pace_api(self):
        """单账号温和节流：两次实际 115 API 调用至少间隔 _P115_API_MIN_INTERVAL_SECONDS。"""
        interval = _pp()._P115_API_MIN_INTERVAL_SECONDS
        if interval <= 0:
            return
        pace_lock = getattr(self, "_pace_lock", None)
        if pace_lock is None:
            return
        with pace_lock:
            now = _pp().time.monotonic()
            last = float(getattr(self, "_last_api_mono", 0.0) or 0.0)
            wait = interval - (now - last)
            if wait > 0:
                _pp().time.sleep(wait + random.uniform(0.0, 0.03))
            self._last_api_mono = _pp().time.monotonic()

    def is_risk_cooled_down(self) -> bool:
        """账号是否处于 115 风控熔断静默期（含底层 fs_files 405 冷却）。"""
        now = _pp().time.monotonic()
        if now < float(getattr(self, "_risk_cooldown_until", 0.0) or 0.0):
            return True
        client = getattr(self, "client", None)
        if client is not None and callable(getattr(client, "is_fs_files_rate_limited", None)):
            try:
                if client.is_fs_files_rate_limited() is True:
                    return True
            except Exception:
                pass
        return False

    def risk_cooldown_remaining(self) -> float:
        now = _pp().time.monotonic()
        rem = max(0.0, float(getattr(self, "_risk_cooldown_until", 0.0) or 0.0) - now)
        if rem > 0:
            return rem
        client = getattr(self, "client", None)
        if client is not None and callable(getattr(client, "is_fs_files_rate_limited", None)):
            try:
                if client.is_fs_files_rate_limited() is True:
                    return max(1.0, float(getattr(client, "_fs_files_405_until", 0.0) or 0.0) - now)
            except Exception:
                pass
        return 0.0

    def mark_risk_event(self, reason: str, *, severe: bool = False) -> float:
        """记录 115 风控/限流事件；达到阈值后触发账号级指数退避静默（2m -> 5m -> 15m）。"""
        lock = getattr(self, "_risk_lock", None)
        if lock is None:
            return 0.0
        now = _pp().time.monotonic()
        with lock:
            if now - float(getattr(self, "_risk_last_event_mono", 0.0) or 0.0) > 1800:
                self._risk_strikes = 0
                self._risk_soft_strikes = 0
            self._risk_last_event_mono = now
            if not severe:
                self._risk_soft_strikes = int(getattr(self, "_risk_soft_strikes", 0) or 0) + 1
                if self._risk_soft_strikes < _pp()._RISK_SOFT_STRIKE_THRESHOLD:
                    return 0.0
                self._risk_soft_strikes = 0
            self._risk_strikes = int(getattr(self, "_risk_strikes", 0) or 0) + 1
            idx = min(self._risk_strikes - 1, len(_pp()._RISK_COOLDOWN_LADDER) - 1)
            cooldown = float(_pp()._RISK_COOLDOWN_LADDER[idx])
            self._risk_cooldown_until = max(float(getattr(self, "_risk_cooldown_until", 0.0) or 0.0), now + cooldown)
            self._risk_reason = str(reason or "115 风控限流")
            _pp().logger.warning(
                "[PlayProxy][风控熔断] 账号 %s 触发账号级静默 %.0fs（第 %d 次，原因：%s），期间优先跳过该账号",
                self.name, cooldown, self._risk_strikes, self._risk_reason,
            )
            return cooldown

    def mark_risk_healthy(self) -> None:
        """正常出链或秒传成功后清零软计数；若熔断已结束则重置阶梯。"""
        lock = getattr(self, "_risk_lock", None)
        if lock is None:
            return
        now = _pp().time.monotonic()
        with lock:
            self._risk_soft_strikes = 0
            if now >= float(getattr(self, "_risk_cooldown_until", 0.0) or 0.0):
                self._risk_strikes = 0
                self._risk_reason = ""

    def _load_persisted_dir_cache(self):
        """启动时把磁盘上未过期的 目录->cid 回填进内存缓存，冷启动免逐级列目录。"""
        if not self._dir_store:
            return
        try:
            for dir_lower, (cid, remain) in self._dir_store.load_account(self.name).items():
                self._dir_cid_cache.set(dir_lower, cid, max(60, int(remain)))
        except Exception as exc:
            _pp().logger.warning("[PlayProxy] %s 加载目录 cid 缓存失败: %s", self.name, exc)

    def _persist_dir_cid(self, dir_lower: str, cid: str):
        if not self._dir_store:
            return
        try:
            self._dir_store.set(self.name, dir_lower, cid)
        except Exception as exc:
            _pp().logger.debug("[PlayProxy:%s] 持久化目录 cid 缓存失败(%s): %s", self.name, dir_lower, exc)

    def _invalidate_dir_cid(self, rel_dir: str):
        """目录 cid 疑似陈旧（目录被删/重建）时，同时清掉内存与磁盘缓存。"""
        key = rel_dir.strip("/").lower()
        self._dir_cid_cache.delete(key)
        if self._dir_store:
            try:
                self._dir_store.delete(self.name, key)
            except Exception as exc:
                _pp().logger.debug("[PlayProxy:%s] 清理目录 cid 缓存失败(%s): %s", self.name, key, exc)

    def _peek_dir_cid(self, rel_dir: str):
        """仅查询缓存（内存或磁盘），不触发列目录；无缓存或为不存在负缓存返回 None。"""
        key = rel_dir.strip("/").lower()
        hit = self._dir_cid_cache.get(key)
        if hit:
            return hit
        if hit == "":
            return None
        if self._dir_store:
            try:
                ent = self._dir_store.get(self.name, key)
                if ent:
                    return ent[0]
            except Exception as exc:
                _pp().logger.debug("[PlayProxy:%s] 读取目录 cid 缓存失败(%s): %s", self.name, key, exc)
        return None

    @property
    def available(self) -> bool:
        return bool(self.client and self.client.p115_client)

    def status(self) -> dict:
        return {
            "name": self.name,
            "cloud": "115",
            "configured": bool(self.cookie),
            "available": self.available,
            "init_error": getattr(self.client, "p115_client_init_error", "") if self.client else "未配置 Cookie",
            "risk_cooldown_remaining": round(self.risk_cooldown_remaining(), 1),
            "risk_reason": str(getattr(self, "_risk_reason", "") or ""),
        }

    # ---------- 目录 / 文件定位 ----------
    def _find_child(self, parent_cid: str, name: str, want_dir: bool, _state=None,
                    *, parent_rel=None, cache_ttl: int = 600):
        """在 parent_cid 下找 name（want_dir 区分目录/文件），找不到返回 None。

        若传入 _state dict，则仅当 API 调用失败时置 _state["dir_invalid"]=True——
        用于区分「目录有效但文件不存在」（如 .strm 在云端只有同名 .mkv）和「目录
        cid 已失效」（API 报错），避免把前者误判为后者而触发昂贵的逐级重解析。

        当 want_dir=True 且提供 parent_rel（字符串，根目录为 ""）时，顺带把本页
        所有兄弟子目录的 cid 预填进内存 _dir_cid_cache，同父目录切换剧集免重复列目录。
        """
        offset = 0
        name_l = name.lower()
        dir_cache = getattr(self, "_dir_cid_cache", None) if (want_dir and parent_rel is not None) else None
        rel_prefix = str(parent_rel or "").strip("/").lower() if parent_rel is not None else ""
        while True:
            self._pace_api()
            resp = self.client.list_folder_items(parent_cid, offset=offset, limit=200)
            if not resp.get("success"):
                if _state is not None:
                    _state["dir_invalid"] = True
                return None
            items = resp.get("items") or []
            matched = None
            for item in items:
                is_dir = bool(item.get("is_dir"))
                iname = str(item.get("name", ""))
                iname_l = iname.lower()
                if dir_cache is not None and is_dir and iname_l:
                    iid = str(item.get("id") or "")
                    if iid:
                        sib_key = f"{rel_prefix}/{iname_l}" if rel_prefix else iname_l
                        dir_cache.set(sib_key, iid, cache_ttl)
                if matched is None and is_dir == want_dir and iname_l == name_l:
                    matched = item
            if matched is not None:
                return matched
            if len(items) < 200:
                return None
            offset += 200

    def resolve_dir_cid(self, rel_dir: str, ttl: int = 600):
        """把相对目录路径解析成 cid（逐级列目录，带多级前缀缓存）。失败返回 None。

        缓存层级：内存 TTLCache -> 磁盘持久化（重启存活）-> 最深已缓存前缀往下逐级列目录。
        """
        rel_dir = rel_dir.strip("/")
        if not rel_dir:
            return "0"
        cache_key = rel_dir.lower()
        cached = self._dir_cid_cache.get(cache_key)
        if cached == "":
            return None
        if cached is not None:
            return cached
        parts = rel_dir.split("/")
        # 若任一祖先目录在内存中已有「不存在」负缓存（如无媒体库的播放小号没有「电影/电视剧」顶层目录），
        # 直接 0 API 毫秒返回 None，避免每次换片都重复列根目录并触发节流等待
        for idx in range(1, len(parts)):
            anc_key = "/".join(parts[:idx]).lower()
            if self._dir_cid_cache.get(anc_key) == "":
                return None
        # 内存 miss 回查磁盘：容器重启后冷启动免逐级列目录
        if self._dir_store:
            try:
                ent = self._dir_store.get(self.name, cache_key)
            except Exception:
                ent = None
            if ent:
                cid, remain = ent
                self._dir_cid_cache.set(cache_key, cid, max(60, int(remain)))
                return cid

        # 从最深父前缀往上找已有缓存，同库换剧直接从父目录续查、免从根目录 "0" 重列
        cid = "0"
        start_idx = 0
        for idx in range(len(parts) - 1, 0, -1):
            prefix_rel = "/".join(parts[:idx])
            prefix_cid = self._peek_dir_cid(prefix_rel)
            if prefix_cid is not None:
                cid = str(prefix_cid)
                self._dir_cid_cache.set(prefix_rel.lower(), cid, ttl)
                start_idx = idx
                break

        for idx in range(start_idx, len(parts)):
            part = parts[idx]
            parent_rel = "/".join(parts[:idx])
            state = {}
            item = self._find_child(cid, part, want_dir=True, _state=state, parent_rel=parent_rel, cache_ttl=ttl)
            if not item:
                # 若从已缓存的中间前缀续查失败（中间目录可能被删/重建），回退从根目录重查一次
                if start_idx > 0 and idx == start_idx:
                    stale_prefix = "/".join(parts[:start_idx])
                    self._invalidate_dir_cid(stale_prefix)
                    return self.resolve_dir_cid(rel_dir, ttl=ttl)
                # 仅在 API 正常返回（非 405/网络报错）时写入 300s 内存负缓存，不落盘
                if not state.get("dir_invalid"):
                    missing_key = "/".join(parts[:idx + 1]).lower()
                    self._dir_cid_cache.set(missing_key, "", 300)
                return None
            cid = str(item["id"])
            prefix_key = "/".join(parts[:idx + 1]).lower()
            self._dir_cid_cache.set(prefix_key, cid, ttl)
            self._persist_dir_cid(prefix_key, cid)
        return cid

    @staticmethod
    def _item_to_meta(item: dict, fallback_name: str = "") -> dict:
        return {
            "id": str(item.get("id") or ""),
            "name": str(item.get("name") or fallback_name),
            "sha1": str(item.get("sha1") or "").upper(),
            "size": int(item.get("size") or 0),
            "pickcode": str(item.get("pickcode") or ""),
        }

    def _scan_dir_for_file(self, dir_cid: str, parent: str, target_name: str,
                           ttl: int = 300, _state=None):
        """单次列目录同时完成：精确匹配、.strm 同主干视频匹配、同目录兄弟文件缓存预填。

        收益：
        1. .strm 不再先列一遍目录找 .strm 再列第二遍找 .mkv（API 请求直接减半）；
        2. 同季/同目录下其他集数同步写入 _file_meta_cache，换集连播 0 次列目录；
        3. 记录同目录视频列表供下一集后台预热使用。
        """
        target_l = target_name.lower()
        is_strm = target_l.endswith(".strm")
        strm_stem = target_l[:-5] if is_strm else ""
        parent_l = parent.strip("/").lower()
        exact_match = None
        strm_match = None
        video_names = []
        dir_videos_cache = getattr(self, "_dir_videos_cache", None)
        offset = 0

        while True:
            self._pace_api()
            resp = self.client.list_folder_items(dir_cid, offset=offset, limit=200)
            if not resp.get("success"):
                if _state is not None:
                    _state["dir_invalid"] = True
                return None
            raw_items = resp.get("items") or []
            for entry in raw_items:
                if entry.get("is_dir"):
                    continue
                cname = str(entry.get("name") or "")
                if not cname:
                    continue
                cname_l = cname.lower()
                meta = self._item_to_meta(entry, cname)
                # 顺手缓存同目录所有兄弟文件，换集连播直接命中内存
                sibling_key = f"{parent_l}/{cname_l}" if parent_l else cname_l
                self._file_meta_cache.set(sibling_key, meta, ttl)
                cstem, cext = os.path.splitext(cname)
                if cext.lower() in _pp()._VIDEO_EXTS:
                    video_names.append(cname)
                    # 同时缓存同名 .strm 键（不覆盖真实 .strm 文件）
                    strm_alias = f"{parent_l}/{cstem.lower()}.strm" if parent_l else f"{cstem.lower()}.strm"
                    if self._file_meta_cache.get(strm_alias) is None:
                        self._file_meta_cache.set(strm_alias, meta, ttl)
                if exact_match is None and cname_l == target_l:
                    exact_match = entry
                elif is_strm and strm_match is None and cstem.lower() == strm_stem and cext.lower() in _pp()._VIDEO_EXTS:
                    strm_match = entry

            # 精确命中即可提前结束（当页兄弟文件已完成预填）
            if exact_match is not None:
                if dir_videos_cache is not None and video_names:
                    dir_videos_cache.set(parent_l, video_names, ttl)
                return exact_match
            if len(raw_items) < 200:
                break
            offset += 200

        if dir_videos_cache is not None and video_names:
            dir_videos_cache.set(parent_l, video_names, ttl)
        if strm_match is not None:
            _pp().logger.info("[PlayProxy] strm 命中云端文件: %s -> %s", target_name, strm_match.get("name"))
            return strm_match
        return None

    def locate_file(self, rel_path: str, ttl: int = 300):
        """按网盘相对路径定位文件，返回 {id,name,sha1,size,pickcode} 或 None。"""
        rel_path = rel_path.strip("/")
        if not rel_path:
            return None
        cache_key = rel_path.lower()
        cached = self._file_meta_cache.get(cache_key)
        if cached is not None:
            return cached or None
        parts = rel_path.split("/")
        parent = "/".join(parts[:-1])
        had_cached_dir = bool(parent) and self._peek_dir_cid(parent) is not None
        dir_cid = self.resolve_dir_cid(parent)
        if dir_cid is None:
            self._file_meta_cache.set(cache_key, False, 60)
            return None
        state = {}
        item = self._scan_dir_for_file(dir_cid, parent, parts[-1], ttl=ttl, _state=state)
        if not item and had_cached_dir and state.get("dir_invalid"):
            # 仅当 API 调用失败（目录 cid 可能陈旧，被删/重建）才兜底重解析；文件翻页
            # 没找到（如 .strm 云端只有同名 .mkv）不在此列，否则每次 strm 起播都白付逐级列目录
            self._invalidate_dir_cid(parent)
            dir_cid2 = self.resolve_dir_cid(parent)
            if dir_cid2 and dir_cid2 != dir_cid:
                _pp().logger.info("[PlayProxy] %s 目录 cid 已更新 %s -> %s，重找文件: %s",
                            self.name, dir_cid, dir_cid2, rel_path)
                dir_cid = dir_cid2
                item = self._scan_dir_for_file(dir_cid, parent, parts[-1], ttl=ttl, _state=state)
        if not item:
            self._file_meta_cache.set(cache_key, False, 60)
            return None
        meta = self._item_to_meta(item, parts[-1])
        self._file_meta_cache.set(cache_key, meta, ttl)
        return meta

    # ---------- 跨盘模糊定位（光鸭劫持115用） ----------
    def locate_file_fuzzy(self, rel_path: str, ttl: int = 300):
        """模糊定位：同目录下按集号/归一化文件名匹配。失败返回 None。

        场景：光鸭路径劫持到 115 出链——两盘目录结构一致，但文件名可能带不同
        质量标签尾巴（如 光鸭「xxx.S01E01.第1集.DV.mkv」 vs 115「xxx.S01E01.
        第1集.mkv」）。匹配优先级：SxxExx 集号 → 归一化主干相等/互为前缀 →
        目录内唯一视频文件。
        """
        rel_path = (rel_path or "").strip("/")
        if not rel_path:
            return None
        cache_key = "fz:" + rel_path.lower()
        cached = self._file_meta_cache.get(cache_key)
        if cached is not None:
            return cached or None
        meta = self._locate_file_fuzzy_uncached(rel_path)
        self._file_meta_cache.set(cache_key, meta or False, ttl if meta else 60)
        return meta

    def _locate_file_fuzzy_uncached(self, rel_path: str):
        parts = rel_path.split("/")
        target = parts[-1]
        stem, ext = os.path.splitext(target)
        # .strm 对应同主干真实视频；非视频后缀（nfo/jpg 等）不参与模糊定位
        if ext.lower() not in _pp()._VIDEO_EXTS and ext.lower() != ".strm":
            return None
        parent = "/".join(parts[:-1])
        had_cached_dir = bool(parent) and self._peek_dir_cid(parent) is not None
        dir_cid = self.resolve_dir_cid(parent)
        if dir_cid is None:
            return None
        candidates = []
        offset = 0
        retried_stale = False
        while True:
            self._pace_api()
            resp = self.client.list_folder_items(dir_cid, offset=offset, limit=200)
            if not resp.get("success"):
                # 列目录失败且 cid 来自缓存：可能是陈旧 cid（目录被删/重建），失效重解析一次
                if offset == 0 and had_cached_dir and not retried_stale:
                    retried_stale = True
                    self._invalidate_dir_cid(parent)
                    dir_cid2 = self.resolve_dir_cid(parent)
                    if dir_cid2 and dir_cid2 != dir_cid:
                        _pp().logger.info("[PlayProxy] %s 目录 cid 已更新 %s -> %s，重列目录: %s",
                                    self.name, dir_cid, dir_cid2, parent)
                        dir_cid = dir_cid2
                        continue
                return None
            items = [i for i in (resp.get("items") or []) if not i.get("is_dir")]
            for it in items:
                nm = str(it.get("name") or "")
                cstem, cext = os.path.splitext(nm)
                if cext.lower() in _pp()._VIDEO_EXTS:
                    candidates.append((cstem, it))
            if len(items) < 200:
                break
            offset += 200
        if not candidates:
            return None
        candidates.sort(key=lambda x: x[0].lower())
        # 1) SxxExx 集号匹配（须叠加剧名主干校验，防止同目录混剧错配）
        stem_l = stem.lower()
        m_ep = _pp()._EP_RE.search(stem_l)
        if m_ep:
            se = (int(m_ep.group(1)), int(m_ep.group(2)))
            norm_t_noep = _pp()._EP_RE.sub("", _pp()._normalize_video_stem(stem))
            ep_hits = []
            for cstem, it in candidates:
                cm = _pp()._EP_RE.search(cstem.lower())
                if not cm or (int(cm.group(1)), int(cm.group(2))) != se:
                    continue
                if norm_t_noep:
                    norm_c_noep = _pp()._EP_RE.sub("", _pp()._normalize_video_stem(cstem))
                    if not (norm_c_noep and (norm_c_noep == norm_t_noep
                            or norm_t_noep.startswith(norm_c_noep)
                            or norm_c_noep.startswith(norm_t_noep))):
                        continue
                ep_hits.append((cstem, it))
            if ep_hits:
                return self._fuzzy_meta(self._pick_fuzzy(ep_hits, stem_l), rel_path, "ep")
        # 2) 归一化主干匹配（相等或互为前缀，覆盖质量尾巴差异）
        norm_t = _pp()._normalize_video_stem(stem)
        if norm_t:
            norm_hits = []
            for cstem, it in candidates:
                norm_c = _pp()._normalize_video_stem(cstem)
                if norm_c and (norm_c == norm_t or norm_t.startswith(norm_c) or norm_c.startswith(norm_t)):
                    norm_hits.append((cstem, it))
            if norm_hits:
                return self._fuzzy_meta(self._pick_fuzzy(norm_hits, stem_l), rel_path, "norm")
        # 3) 目录内唯一视频文件
        if len(candidates) == 1:
            return self._fuzzy_meta(candidates[0], rel_path, "single")
        return None

    @staticmethod
    def _pick_fuzzy(hits, target_stem_l: str):
        """多候选时选与目标共同前缀最长的（同集多质量版取命名最相近的）。"""
        if len(hits) == 1:
            return hits[0]
        from os.path import commonprefix
        return max(hits, key=lambda h: len(commonprefix([h[0].lower(), target_stem_l])))

    def _fuzzy_meta(self, chosen, rel_path: str, via: str):
        cstem, item = chosen
        meta = {
            "id": str(item.get("id") or ""),
            "name": str(item.get("name") or cstem),
            "sha1": str(item.get("sha1") or "").upper(),
            "size": int(item.get("size") or 0),
            "pickcode": str(item.get("pickcode") or ""),
        }
        _pp().logger.info("[PlayProxy] %s 模糊定位命中(%s): %s -> %s", self.name, via, rel_path, meta["name"])
        return meta

    def get_download_url(self, pickcode: str, user_agent: str = ""):
        if not self.available:
            return None
        try:
            self._pace_api()
            download = self.client.p115_client.download_url(
                str(pickcode), strict=True, user_agent=user_agent or None)
            url = str(download)
            if url:
                self.mark_risk_healthy()
            return url or None
        except Exception as exc:
            _pp().logger.warning("[PlayProxy] %s 获取直链失败: %s", self.name, exc)
            if _pp()._looks_like_115_risk_error(exc):
                self.mark_risk_event(f"download_url 限流/405: {exc}", severe=True)
            return None

    # ---------- 播放副本 ----------
    def ensure_play_copy_cid(self):
        return self.resolve_dir_cid(self.play_copy_dir) or self._create_play_copy_dir()

    def _create_play_copy_dir(self):
        if not self.available:
            init_err = getattr(self.client, "p115_client_init_error", "") if self.client else "未配置 Cookie"
            _pp().logger.warning("[PlayProxy] %s 账号不可用，无法创建/解析播放目录 %s（init_error=%s）",
                           self.name, self.play_copy_dir, init_err or "无")
            return None
        resp = self.client.ensure_folder_path("0", [self.play_copy_dir])
        if resp.get("success") and resp.get("cid"):
            cid = str(resp["cid"])
            self._dir_cid_cache.set(self.play_copy_dir.lower(), cid, 3600)
            self._persist_dir_cid(self.play_copy_dir.lower(), cid)
            return cid
        # ensure_folder_path 失败：打印具体原因（限流/风控/目录被删/创建失败等），避免「播放目录不可用」静默吞错
        _pp().logger.warning("[PlayProxy] %s 播放目录 %s 创建/解析失败: %s（error=%s code=%s errno=%s）",
                       self.name, self.play_copy_dir,
                       resp.get("message") or "无", resp.get("error") or "无",
                       resp.get("error_code"), resp.get("errno"))
        # ensure_folder_path 失败时兜底再查一次（可能并发已建）
        return self.resolve_dir_cid(self.play_copy_dir)

    def find_play_copy(self, play_cid: str, name: str, size: int, *, force_refresh: bool = False):
        name_l = name.lower()
        size_i = int(size or 0)
        copy_cache = getattr(self, "_play_copy_cache", None)
        synced_cache = getattr(self, "_play_copy_dir_synced", None)
        cache_key = (str(play_cid), name_l, size_i)
        if copy_cache is not None and not force_refresh:
            hit = copy_cache.get(cache_key)
            if hit is not None:
                return hit
            # 120s 内已全量扫描过该播放目录，且本进程新秒传的副本都会同步写进 _play_copy_cache，
            # 冷集未命中时直接返回 None，免每次翻页扫描整个 RediaPlay 目录
            if synced_cache is not None and synced_cache.get(str(play_cid)):
                return None
        offset = 0
        matched = None
        while True:
            self._pace_api()
            resp = self.client.list_folder_items(play_cid, offset=offset, limit=200)
            if not resp.get("success"):
                return None
            raw_items = resp.get("items") or []
            for item in raw_items:
                if item.get("is_dir"):
                    continue
                iname_l = str(item.get("name", "")).lower()
                isize = int(item.get("size") or 0)
                if copy_cache is not None and iname_l and item.get("pickcode"):
                    copy_cache.set((str(play_cid), iname_l, isize), item, 600)
                    if isize:
                        copy_cache.set((str(play_cid), iname_l, 0), item, 600)
                if matched is None and iname_l == name_l:
                    if size_i and isize != size_i:
                        continue
                    matched = item
            if len(raw_items) < 200:
                if synced_cache is not None:
                    synced_cache.set(str(play_cid), True, 120)
                return matched
            if matched is not None:
                return matched
            offset += 200

    def list_play_copy_items(self) -> list:
        """列出专用播放副本目录（play_copy_dir）中的全部文件（非递归，严禁根目录）。"""
        if not self.available or not self.client:
            return []
        if not callable(getattr(self.client, "list_folder_items", None)):
            return []
        dir_name = str(self.play_copy_dir or "").strip().strip("/")
        if not dir_name or dir_name == "0":
            return []
        play_cid = self.resolve_dir_cid(dir_name)
        if not play_cid or str(play_cid).strip() == "0":
            return []
        collected = []
        seen_ids = set()
        offset = 0
        for _ in range(50):  # 最多扫 50 页（10,000 个文件）
            self._pace_api()
            resp = self.client.list_folder_items(play_cid, offset=offset, limit=200)
            if not isinstance(resp, dict) or not resp.get("success"):
                _pp().logger.warning(
                    "[PlayProxy] 扫描 %s 播放副本目录 %s 失败: %s",
                    self.name, dir_name, (resp or {}).get("message") if isinstance(resp, dict) else resp,
                )
                break
            raw_items = resp.get("items") or []
            for item in raw_items:
                if item.get("is_dir"):
                    continue
                fid = str(item.get("id") or "").strip()
                if not fid or fid == "0" or fid in seen_ids:
                    continue
                seen_ids.add(fid)
                collected.append({
                    "file_id": fid,
                    "name": str(item.get("name") or ""),
                    "mtime": item.get("mtime", 0),
                })
            if len(raw_items) < 200:
                break
            offset += 200
        return collected

    def second_transfer_from(self, source: "PlayAccount115", meta: dict, play_cid: str):
        """把 source 账号里的文件秒传到本账号的播放目录，返回 {'pickcode','file_id','name'} 或 None。"""
        if not (self.available and source.available):
            return None
        if not meta.get("sha1") or not meta.get("size"):
            return None

        existing = self.find_play_copy(play_cid, meta["name"], meta["size"])
        if existing and existing.get("pickcode"):
            return {"pickcode": str(existing["pickcode"]), "file_id": str(existing.get("id") or ""), "name": meta["name"], "reused": True}

        range_reader = None
        if meta.get("pickcode"):
            src_client = source.client
            src_pickcode = meta["pickcode"]
            range_reader = lambda sign_check: src_client.read_remote_range(src_pickcode, sign_check)

        self._pace_api()
        check = self.client.check_file_exists(
            meta["sha1"], int(meta["size"]), meta["name"],
            target=f"U_1_{play_cid}", file_path=None, range_reader=range_reader,
        )
        if not (check.get("success") and check.get("can_transfer")):
            msg = check.get("message")
            _pp().logger.warning("[PlayProxy] 秒传到 %s 失败: %s", self.name, msg)
            if _pp()._looks_like_115_risk_error(msg) or check.get("http_status") == 405:
                self.mark_risk_event(f"upload_init 限流/405: {msg}", severe=True)
            return None
        self.mark_risk_healthy()

        pickcode = str(check.get("pickcode") or "")
        raw_fid = check.get("file_id") or ""
        file_id = str(raw_fid) if raw_fid and str(raw_fid) != "0" else ""
        if not pickcode:
            copied = self.find_play_copy(play_cid, meta["name"], meta["size"], force_refresh=True)
            if copied:
                pickcode = str(copied.get("pickcode") or "")
                file_id = file_id or str(copied.get("id") or "")
        if not pickcode:
            return None
        if not file_id:
            file_id = _pp()._pickcode_to_file_id(pickcode)
        # 仅写入播放副本缓存，不再全局清空 _file_meta_cache（避免误伤其他剧的元数据缓存）
        copy_cache = getattr(self, "_play_copy_cache", None)
        if copy_cache is not None:
            size_i = int(meta.get("size") or 0)
            copy_item = {"pickcode": pickcode, "id": file_id, "name": meta["name"], "size": size_i}
            copy_cache.set((str(play_cid), meta["name"].lower(), size_i), copy_item, 600)
            if size_i:
                copy_cache.set((str(play_cid), meta["name"].lower(), 0), copy_item, 600)
        return {"pickcode": pickcode, "file_id": file_id, "name": meta["name"], "reused": False}


class PlayAccount123:
    """123 云盘播放账号。

    优先账密登录（user.123pan.cn 登录 + www.123684.com/b/api 业务接口，与 Redia 同链路，无需开发者权益包）；
    未配账密时回退 OpenAPI（clientID/clientSecret，业务接口需开发者权益包权益）。
    """

    cloud = "123"
    OPEN_API = "https://open-api.123pan.com"
    WEB_LOGIN_URL = "https://user.123pan.cn/api/user/sign_in"   # 123 账密登录（明文密码走 HTTPS，密码规则 6-16 位）
    WEB_API = "https://www.123684.com"                          # 123 Web 业务接口（123 轮换域名之一，Redia 同款）

    def __init__(self, name: str, conf: dict):
        self.name = name
        self.username = str(conf.get("username") or "").strip()
        self.password = str(conf.get("password") or "")
        self.client_id = str(conf.get("client_id") or "").strip()
        self.client_secret = str(conf.get("client_secret") or "").strip()
        self._mode = "web" if (self.username and self.password) else "open"
        self._token = ""
        self._token_expire_ts = 0.0
        self._init_error = ""
        self._token_dir = os.path.join(_pp().CONFIG_DIR, "123_token")
        safe_id = re.sub(r"[^A-Za-z0-9_-]", "_", self.username or self.client_id)
        self._token_file = os.path.join(self._token_dir, f"{safe_id}.json") if safe_id else ""
        self._file_id_cache = _pp()._TTLCache()   # 目录路径 -> fileId
        self._file_path_cache = _pp()._TTLCache() # "file:{parent_id}:{名称小写}" -> meta / False
        self._meta_cache = _pp()._TTLCache(max_items=2048)  # fileId -> 定位时缓存的文件元数据（web download_info 需要 Size/S3KeyFlag/Etag）
        self._load_cached_token()

    @property
    def available(self) -> bool:
        return bool((self.username and self.password) or (self.client_id and self.client_secret))

    def status(self) -> dict:
        return {
            "name": self.name,
            "cloud": "123",
            "mode": self._mode,
            "configured": self.available,
            "available": self.available,
            "init_error": self._init_error,
        }

    # ---------- token ----------
    def _load_cached_token(self):
        try:
            if self._token_file and os.path.isfile(self._token_file):
                with open(self._token_file, encoding="utf-8") as f:
                    data = json.load(f)
                if data.get("token") and float(data.get("expire_ts") or 0) > _pp().time.time() + 300:
                    self._token = data["token"]
                    self._token_expire_ts = float(data["expire_ts"])
        except Exception:
            pass

    def _save_token(self):
        if not self._token_file:
            return
        try:
            _pp()._atomic_write_json(self._token_file, {"token": self._token, "expire_ts": self._token_expire_ts})
        except Exception as exc:
            _pp().logger.debug("[PlayProxy] 123 token 缓存写入失败: %s", exc)

    def _login(self) -> bool:
        if self._mode == "web":
            return self._login_web()
        return self._login_open()

    @staticmethod
    def _jwt_expire(token: str):
        """解码 JWT 的 exp（123 Web 账密登录返回的是长效 JWT，约 90 天）。"""
        try:
            import base64
            payload = token.split(".")[1]
            payload += "=" * (-len(payload) % 4)
            data = json.loads(base64.urlsafe_b64decode(payload))
            return float(data["exp"]) if data.get("exp") else None
        except Exception:
            return None

    def _login_web(self) -> bool:
        try:
            resp = _pp()._http_post(
                self.WEB_LOGIN_URL,
                json={"passport": self.username, "password": self.password, "remember": True},
                headers={"Content-Type": "application/json", "platform": "web", "User-Agent": _pp()._DEFAULT_UA},
                timeout=30,
            )
            data = resp.json() or {}
            info = data.get("data") or {}
            token = str(info.get("accessToken") or info.get("token") or "")
            if token:
                self._token = token
                self._token_expire_ts = self._jwt_expire(token) or _pp().time.time() + 30 * 24 * 3600
                self._save_token()
                _pp().logger.info("[PlayProxy] %s 123 账密登录成功（Web 接口），token 有效期至 %s", self.name,
                            _pp().time.strftime("%Y-%m-%d %H:%M:%S", _pp().time.localtime(self._token_expire_ts)))
                return True
            self._init_error = f"123 账密登录失败: {data.get('message') or resp.status_code}"
            _pp().logger.warning("[PlayProxy] %s %s", self.name, self._init_error)
            return False
        except Exception as exc:
            self._init_error = f"123 账密登录异常: {exc}"
            _pp().logger.warning("[PlayProxy] %s %s", self.name, self._init_error)
            return False

    def _login_open(self) -> bool:
        try:
            resp = _pp()._http_post(
                f"{self.OPEN_API}/api/v1/access_token",
                json={"clientID": self.client_id, "clientSecret": self.client_secret},
                headers={"Content-Type": "application/json", "Platform": "open_platform"},
                timeout=30,
            )
            data = resp.json() or {}
            # 注意：不能写 `data.get("code") or -1`——code=0 是成功，会被 or 短路成 -1 误判失败
            raw_code = data.get("code")
            code = -1 if raw_code is None else int(raw_code)
            if code != 0:
                self._init_error = f"123 获取 access_token 失败: {data.get('message') or resp.status_code}"
                _pp().logger.warning("[PlayProxy] %s %s", self.name, self._init_error)
                return False
            info = data.get("data") or {}
            self._token = str(info.get("accessToken") or "")
            expire_str = str(info.get("expiredAt") or "").replace("/", "-")
            try:
                self._token_expire_ts = _pp().time.mktime(_pp().time.strptime(expire_str[:19], "%Y-%m-%d %H:%M:%S"))
            except Exception:
                self._token_expire_ts = _pp().time.time() + 7 * 24 * 3600
            if self._token:
                self._save_token()
                _pp().logger.info("[PlayProxy] %s 123 access_token 获取成功，有效期至 %s", self.name, expire_str[:19])
                return True
            self._init_error = "123 access_token 返回为空"
            return False
        except Exception as exc:
            self._init_error = f"123 获取 access_token 异常: {exc}"
            _pp().logger.warning("[PlayProxy] %s %s", self.name, self._init_error)
            return False

    def _ensure_token(self) -> bool:
        if self._token and self._token_expire_ts > _pp().time.time() + 300:
            return True
        return self._login()

    def _api_get(self, path: str, params: dict, _retried: bool = False):
        if not self._ensure_token():
            return None
        try:
            resp = _pp()._http_get(
                f"{self.OPEN_API}{path}",
                params=params,
                headers={"Authorization": f"Bearer {self._token}", "Platform": "open_platform"},
                timeout=30,
            )
            data = resp.json() or {}
        except Exception as exc:
            _pp().logger.warning("[PlayProxy] %s 123 API 异常 %s: %s", self.name, path, exc)
            return None
        # 注意：不能写 `int(data.get("code") or -1)`——code=0 是成功，会被 or 短路成 -1 误判失败
        raw_code = data.get("code")
        code = -1 if raw_code is None else int(raw_code)
        if code == 0:
            return data.get("data")
        if code in (401, 1001, 1002) and not _retried:
            self._token = ""
            return self._api_get(path, params, _retried=True)
        _pp().logger.warning("[PlayProxy] %s 123 API 失败 %s: code=%s %s", self.name, path, code, str(data.get("message"))[:120])
        return None

    def _web_get(self, path: str, params: dict, _retried: bool = False):
        """123 Web 老接口 GET（b/api/file/list 等，与 Redia 同链路）。"""
        if not self._ensure_token():
            return None
        try:
            resp = _pp()._http_get(
                f"{self.WEB_API}{path}",
                params=params,
                headers={"Authorization": f"Bearer {self._token}", "platform": "web", "User-Agent": _pp()._DEFAULT_UA},
                timeout=30,
            )
            data = resp.json() or {}
        except Exception as exc:
            _pp().logger.warning("[PlayProxy] %s 123 Web API 异常 %s: %s", self.name, path, exc)
            return None
        raw_code = data.get("code")
        code = -1 if raw_code is None else int(raw_code)
        if code == 0:
            return data.get("data")
        if code == 401 and not _retried:
            self._token = ""
            return self._web_get(path, params, _retried=True)
        _pp().logger.warning("[PlayProxy] %s 123 Web API 失败 %s: code=%s %s", self.name, path, code, str(data.get("message"))[:120])
        return None

    def _web_post(self, path: str, body: dict, _retried: bool = False):
        """123 Web 老接口 POST（b/api/file/download_info 等）。"""
        if not self._ensure_token():
            return None
        try:
            resp = _pp()._http_post(
                f"{self.WEB_API}{path}",
                json=body,
                headers={"Authorization": f"Bearer {self._token}", "platform": "web", "User-Agent": _pp()._DEFAULT_UA},
                timeout=30,
            )
            data = resp.json() or {}
        except Exception as exc:
            _pp().logger.warning("[PlayProxy] %s 123 Web API 异常 %s: %s", self.name, path, exc)
            return None
        raw_code = data.get("code")
        code = -1 if raw_code is None else int(raw_code)
        if code == 0:
            return data.get("data")
        if code == 401 and not _retried:
            self._token = ""
            return self._web_post(path, body, _retried=True)
        _pp().logger.warning("[PlayProxy] %s 123 Web API 失败 %s: code=%s %s", self.name, path, code, str(data.get("message"))[:120])
        return None

    # ---------- 目录 / 文件定位 ----------
    def _iter_children_pages(self, parent_id: str):
        """按页迭代 123 目录子项，命中目标后可提前终止，避免拉完后续无关页。"""
        if self._mode == "web":
            next_id = 0
            seen = set()
            while True:
                data = self._web_get("/b/api/file/list", {
                    "parentfileid": parent_id, "next": next_id, "driveid": 0, "limit": 100,
                    "orderby": "file_id", "orderdirection": "asc",
                    "indirectspace": "false", "event": "homeListFile", "trashed": "false",
                })
                if data is None:
                    return
                batch = data.get("InfoList") or []
                if batch:
                    yield batch
                try:
                    nxt = int(data.get("Next") or -1)
                except (TypeError, ValueError):
                    nxt = -1
                if not batch or nxt < 0 or nxt in seen:
                    return
                seen.add(nxt)
                next_id = nxt
        else:
            last_id = 0
            while True:
                data = self._api_get("/api/v2/file/list", {
                    "parentFileId": parent_id, "limit": 100, "lastFileId": last_id,
                })
                if not data:
                    return
                batch = data.get("fileList") or []
                if batch:
                    yield batch
                last_id = int(data.get("lastFileId") or -1)
                if last_id < 0:
                    return

    def _list_children(self, parent_id: str):
        items = []
        for batch in self._iter_children_pages(parent_id):
            items.extend(batch)
        return items

    @staticmethod
    def _item_to_meta(item: dict) -> dict:
        return {
            "file_id": str(item.get("FileId") or item.get("fileId") or ""),
            "name": str(item.get("FileName") or item.get("filename") or ""),
            "size": int(item.get("Size") or item.get("size") or 0),
            "s3_key_flag": str(item.get("S3KeyFlag") or ""),
            "etag": str(item.get("Etag") or ""),
        }

    def _scan_children_and_cache(self, parent_id: str, name: str, want_dir: bool, allow_strm: bool = False):
        """单趟分页扫描并预填本页所有兄弟目录/文件缓存（含 .strm 同名映射），命中即早停。"""
        name_l = name.lower()
        target_stem = name_l[:-5] if (allow_strm and name_l.endswith(".strm")) else ""
        dir_cache = getattr(self, "_file_id_cache", None)
        file_cache = getattr(self, "_file_path_cache", None)
        meta_cache = getattr(self, "_meta_cache", None)
        video_exts = _pp()._VIDEO_EXTS

        exact_match = None
        strm_match = None
        for batch in self._iter_children_pages(parent_id):
            for item in batch:
                is_dir = bool(int(item.get("Type") or item.get("type") or 0) == 1)
                fname = str(item.get("FileName") or item.get("filename") or "")
                fname_l = fname.lower()
                fid = str(item.get("FileId") or item.get("fileId") or "")
                if is_dir:
                    if dir_cache is not None and fname_l and fid:
                        dir_cache.set(f"dir:{parent_id}:{fname_l}", fid, 3600)
                    if want_dir and exact_match is None and fname_l == name_l:
                        exact_match = item
                else:
                    if fname_l and fid:
                        meta = self._item_to_meta(item)
                        if meta_cache is not None:
                            meta_cache.set(fid, meta, 3600)
                        if file_cache is not None:
                            file_cache.set(f"file:{parent_id}:{fname_l}", meta, 300)
                            cstem, cext = os.path.splitext(fname)
                            if cext.lower() in video_exts:
                                file_cache.set(f"file:{parent_id}:{cstem.lower()}.strm", meta, 300)
                    if not want_dir:
                        if exact_match is None and fname_l == name_l:
                            exact_match = item
                        elif target_stem and strm_match is None:
                            cstem, cext = os.path.splitext(fname)
                            if cstem.lower() == target_stem and cext.lower() in video_exts:
                                strm_match = item
            # 预填完整页兄弟缓存后再早停，既减少翻页又免下一集再列目录
            if exact_match is not None:
                return exact_match
        if not want_dir and strm_match is not None:
            _pp().logger.info("[PlayProxy] strm 命中 123 云端文件: %s -> %s",
                              name, strm_match.get("FileName") or strm_match.get("filename"))
            return strm_match
        return None

    def _find_child_id(self, parent_id: str, name: str, want_dir: bool):
        return self._scan_children_and_cache(parent_id, name, want_dir=want_dir, allow_strm=False)

    def locate_file(self, rel_path: str):
        parts = [p for p in str(rel_path).split("/") if p]
        if not parts:
            return None
        parent_id = "0"
        for part in parts[:-1]:
            cache_key = f"dir:{parent_id}:{part.lower()}"
            dir_id = self._file_id_cache.get(cache_key)
            if dir_id is None:
                item = self._scan_children_and_cache(parent_id, part, want_dir=True)
                dir_id = str(item.get("FileId") or item.get("fileId")) if item else ""
                if dir_id:
                    self._file_id_cache.set(cache_key, dir_id, 3600)
            if not dir_id:
                _pp().logger.warning("[PlayProxy] %s 中未找到目录: %s（%s）", self.name, part, rel_path)
                return None
            parent_id = dir_id

        file_cache = getattr(self, "_file_path_cache", None)
        file_key = f"file:{parent_id}:{parts[-1].lower()}"
        if file_cache is not None:
            cached = file_cache.get(file_key)
            if cached is not None:
                return cached or None

        item = self._scan_children_and_cache(
            parent_id, parts[-1], want_dir=False, allow_strm=parts[-1].lower().endswith(".strm"),
        )
        if not item:
            _pp().logger.warning("[PlayProxy] %s 中未找到文件: %s", self.name, rel_path)
            if file_cache is not None:
                file_cache.set(file_key, False, 60)
            return None
        meta = self._item_to_meta(item)
        if not meta["file_id"]:
            return None
        self._meta_cache.set(meta["file_id"], meta, 3600)
        if file_cache is not None:
            file_cache.set(file_key, meta, 300)
        return meta

    def get_download_url(self, file_id: str, user_agent: str = ""):
        if not self.available:
            return None
        if self._mode == "web":
            meta = self._meta_cache.get(file_id) or {}
            try:
                fid_num = int(file_id)
            except (TypeError, ValueError):
                fid_num = file_id
            data = self._web_post("/b/api/file/download_info", {
                "driveId": 0,
                "fileID": fid_num,
                "Size": meta.get("size") or 0,
                "FileName": meta.get("name") or "",
                "S3KeyFlag": meta.get("s3_key_flag") or "",
                "Etag": meta.get("etag") or "",
            })
            url = str((data or {}).get("DownloadUrl") or "") or None
            return self._unwrap_download_url(url) if url else None
        data = self._api_get("/api/v1/file/download_info", {"fileID": file_id})
        url = str((data or {}).get("downloadUrl") or "")
        if not url:
            # 兼容部分账号用 fileId 参数名
            data = self._api_get("/api/v1/file/download_info", {"fileId": file_id})
            url = str((data or {}).get("downloadUrl") or "")
        return url or None

    def _unwrap_download_url(self, url: str):
        """123 Web 出链统一返回中转页（cjjd18.com/download-v2/?params=base64）。

        这里解码 params 得到 vip-download-cdn 地址，再请求它拿 210 JSON 里的最终流地址
        (data.redirect_url，cjjd19.com，实测不绑定 IP)，直接 302 给播放器即可直连播放，
        与 Redia 效果一致。失败回退原 url（至少给到中转页）。
        """
        if "params=" not in url or "download-v2" not in url:
            return url  # 已是直链形式，直接用
        try:
            import base64
            from urllib.parse import unquote
            p = url.split("params=", 1)[1].split("&", 1)[0]  # 去掉 &s3=0 等后续参数
            p = unquote(p)
            p += "=" * (-len(p) % 4)
            real = base64.urlsafe_b64decode(p).decode()
            resp = _pp()._http_get(
                real,
                headers={"User-Agent": _pp()._DEFAULT_UA, "Referer": f"{self.WEB_API}/"},
                timeout=20,
                allow_redirects=False,
            )
            data = resp.json() or {}
            ru = str((data.get("data") or {}).get("redirect_url") or "")
            if ru:
                _pp().logger.info("[PlayProxy] %s 123 解中转出最终流", self.name)
                return ru
            return url
        except Exception as exc:
            _pp().logger.warning("[PlayProxy] %s 123 解中转失败: %s，回退中转页", self.name, exc)
            return url


class PlayAccountGuangya:
    """光鸭云盘播放账号（原生 API 直出 signedURL，不经过 AList）。

    配置：name + access_token（refresh_token 可选，access_token 失效时自动续期）。
    出链：逐级 fs_files 定位 fileId（目录/文件缓存）→ get_res_download_url 拿 CDN 签名直链。
    与 123 一样不支持跨号秒传，不参与 115 并发阈值路由。
    """

    cloud = "guangya"

    def __init__(self, name: str, conf: dict):
        self.name = name
        self.access_token = str(conf.get("access_token") or "").strip()
        self.refresh_token = str(conf.get("refresh_token") or "").strip()
        self._init_error = ""
        self.client = None
        if self.access_token or self.refresh_token:
            try:
                self.client = _pp().ClientGuangya(self.access_token, self.refresh_token)
            except Exception as exc:
                self._init_error = f"光鸭客户端初始化失败: {exc}"
        self._dir_id_cache = _pp()._TTLCache()    # "dir:{parent_id}:{名称小写}" -> fileId
        self._file_meta_cache = _pp()._TTLCache() # "file:{parent_id}:{名称小写}" -> meta / False

    @property
    def available(self) -> bool:
        return bool(self.client and (self.access_token or self.refresh_token))

    def status(self) -> dict:
        return {
            "name": self.name,
            "cloud": "guangya",
            "configured": bool(self.access_token or self.refresh_token),
            "available": self.available,
            "init_error": self._init_error or ("" if self.client else "未配置光鸭 Token"),
        }

    # ---------- 目录 / 文件定位 ----------
    def _fetch_fs_page(self, parent_id: str, page: int, cursor):
        if cursor is not None:
            return self.client.fs_files(parent_id=parent_id, page=page, page_size=100, cursor=cursor)
        return self.client.fs_files(parent_id=parent_id, page=page, page_size=100)

    def _list_children(self, parent_id: str):
        items = []
        seen = set()
        seen_cursors = set()
        page = 0
        cursor = None
        cg = _pp().ClientGuangya
        while True:
            data = self._fetch_fs_page(parent_id, page, cursor)
            if not cg._ok(data):
                _pp().logger.warning("[PlayProxy] %s 光鸭列目录失败: %s", self.name,
                               cg._message(data, "未知错误"))
                return items
            batch = [cg._normalize_item(raw) for raw in cg._extract_items(data)]
            new_items = []
            for item in batch:
                iid = item.get("id")
                if iid:
                    if iid in seen:
                        continue
                    seen.add(iid)
                new_items.append(item)
            if batch and not new_items:
                _pp().logger.warning("[PlayProxy] %s 光鸭列目录分页重复，提前结束", self.name)
                return items
            items.extend(new_items)
            done, next_cursor = cg._pagination_done(data, len(batch), len(items), page_size=100)
            if done:
                return items
            if next_cursor is not None:
                if next_cursor == cursor or next_cursor in seen_cursors:
                    _pp().logger.warning("[PlayProxy] %s 光鸭列目录游标未前进，提前结束", self.name)
                    return items
                seen_cursors.add(next_cursor)
                cursor = next_cursor
            page += 1

    def _scan_children_and_cache(self, parent_id: str, name: str, want_dir: bool, allow_strm: bool = False):
        """单趟分页扫描并预填整页兄弟目录/文件缓存（含 .strm 同名视频），消除 .strm 二次全目录扫描。"""
        name_l = name.lower()
        target_stem = name_l[:-5] if (allow_strm and name_l.endswith(".strm")) else ""
        dir_cache = getattr(self, "_dir_id_cache", None)
        file_cache = getattr(self, "_file_meta_cache", None)
        video_exts = _pp()._VIDEO_EXTS
        cg = _pp().ClientGuangya

        exact_match = None
        strm_match = None
        seen = set()
        seen_cursors = set()
        total_collected = 0
        page = 0
        cursor = None
        while True:
            data = self._fetch_fs_page(parent_id, page, cursor)
            if not cg._ok(data):
                _pp().logger.warning("[PlayProxy] %s 光鸭列目录失败: %s", self.name,
                               cg._message(data, "未知错误"))
                break
            batch = [cg._normalize_item(raw) for raw in cg._extract_items(data)]
            new_count = 0
            for item in batch:
                is_dir = bool(item.get("is_dir"))
                iname = str(item.get("name") or "")
                iname_l = iname.lower()
                iid = str(item.get("id") or "")
                if iid:
                    if iid in seen:
                        continue
                    seen.add(iid)
                new_count += 1
                if is_dir:
                    if dir_cache is not None and iname_l and iid:
                        dir_cache.set(f"dir:{parent_id}:{iname_l}", iid, 3600)
                    if want_dir and exact_match is None and iname_l == name_l:
                        exact_match = item
                else:
                    if file_cache is not None and iname_l and iid:
                        try:
                            isize = int(item.get("size") or 0)
                        except (TypeError, ValueError):
                            isize = 0
                        meta = {"file_id": iid, "name": iname, "size": isize}
                        file_cache.set(f"file:{parent_id}:{iname_l}", meta, 300)
                        cstem, cext = os.path.splitext(iname)
                        if cext.lower() in video_exts:
                            file_cache.set(f"file:{parent_id}:{cstem.lower()}.strm", meta, 300)
                    if not want_dir:
                        if exact_match is None and iname_l == name_l:
                            exact_match = item
                        elif target_stem and strm_match is None:
                            cstem, cext = os.path.splitext(iname)
                            if cstem.lower() == target_stem and cext.lower() in video_exts:
                                strm_match = item
            total_collected += new_count
            # 预填完整页兄弟缓存后命中即早停
            if exact_match is not None:
                return exact_match
            if batch and new_count == 0:
                _pp().logger.warning("[PlayProxy] %s 光鸭列目录分页重复，提前结束", self.name)
                break
            done, next_cursor = cg._pagination_done(data, len(batch), total_collected, page_size=100)
            if done:
                break
            if next_cursor is not None:
                if next_cursor == cursor or next_cursor in seen_cursors:
                    _pp().logger.warning("[PlayProxy] %s 光鸭列目录游标未前进，提前结束", self.name)
                    break
                seen_cursors.add(next_cursor)
                cursor = next_cursor
            page += 1
        if not want_dir and strm_match is not None:
            _pp().logger.info("[PlayProxy] strm 命中云端文件: %s -> %s", name, strm_match.get("name"))
            return strm_match
        return None

    def _find_child(self, parent_id: str, name: str, want_dir: bool):
        return self._scan_children_and_cache(parent_id, name, want_dir=want_dir, allow_strm=False)

    def locate_file(self, rel_path: str):
        """按网盘相对路径定位文件，返回 {file_id,name,size} 或 None（.strm 自动回退同名视频文件）。"""
        parts = [p for p in str(rel_path).split("/") if p]
        if not parts:
            return None
        try:
            parent_id = ""
            for part in parts[:-1]:
                cache_key = f"dir:{parent_id}:{part.lower()}"
                dir_id = self._dir_id_cache.get(cache_key)
                if dir_id is None:
                    item = self._scan_children_and_cache(parent_id, part, want_dir=True)
                    dir_id = str(item.get("id") or "") if item else ""
                    if dir_id:
                        self._dir_id_cache.set(cache_key, dir_id, 3600)
                if not dir_id:
                    _pp().logger.warning("[PlayProxy] %s 中未找到目录: %s（%s）", self.name, part, rel_path)
                    return None
                parent_id = dir_id

            file_key = f"file:{parent_id}:{parts[-1].lower()}"
            cached = self._file_meta_cache.get(file_key)
            if cached is not None:
                return cached or None

            item = self._scan_children_and_cache(
                parent_id, parts[-1], want_dir=False, allow_strm=parts[-1].lower().endswith(".strm"),
            )
            if not item:
                _pp().logger.warning("[PlayProxy] %s 中未找到文件: %s", self.name, rel_path)
                self._file_meta_cache.set(file_key, False, 60)
                return None
            try:
                size = int(item.get("size") or 0)
            except (TypeError, ValueError):
                size = 0
            meta = {
                "file_id": str(item.get("id") or ""),
                "name": str(item.get("name") or parts[-1]),
                "size": size,
            }
            if not meta["file_id"]:
                return None
            self._file_meta_cache.set(file_key, meta, 300)
            return meta
        except _pp().GuangyaAuthError as exc:
            self._init_error = str(exc)
            _pp().logger.warning("[PlayProxy] %s 光鸭鉴权失败: %s", self.name, exc)
            return None
        except Exception as exc:
            _pp().logger.warning("[PlayProxy] %s 光鸭定位文件异常 %s: %s", self.name, rel_path, exc)
            return None

    def get_download_url(self, file_id: str, user_agent: str = ""):
        if not self.available:
            return None
        try:
            url, err = self.client.get_download_url(file_id)
        except _pp().GuangyaAuthError as exc:
            self._init_error = str(exc)
            _pp().logger.warning("[PlayProxy] %s 光鸭鉴权失败: %s", self.name, exc)
            return None
        except Exception as exc:
            _pp().logger.warning("[PlayProxy] %s 获取光鸭直链异常: %s", self.name, exc)
            return None
        if not url:
            _pp().logger.warning("[PlayProxy] %s 获取光鸭直链失败: %s", self.name, err or "未知错误")
            return None
        return url


class PlayCopyRegistry:
    """登记播放副本，供定时清理。"""

    def __init__(self, path: str = _pp().PLAY_COPIES_FILE):
        self.path = path
        self._lock = threading.Lock()
        self._records = self._load()

    def _load(self):
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                data = json.load(f)
            return data if isinstance(data, list) else []
        except Exception:
            return []

    def _save(self):
        _pp()._atomic_write_json(self.path, self._records, indent=2)

    def add(self, account: str, file_id: str, name: str):
        if not file_id:
            return
        with self._lock:
            if any(r.get("account") == account and r.get("file_id") == file_id for r in self._records):
                return
            self._records.append({
                "account": account, "file_id": file_id, "name": name,
                "added_at": _pp().time.strftime("%Y-%m-%d %H:%M:%S"),
            })
            try:
                self._save()
            except Exception as exc:
                _pp().logger.warning("[PlayProxy] 保存播放副本登记失败: %s", exc)

    def take_account_records(self, account: str):
        with self._lock:
            mine = [r for r in self._records if r.get("account") == account]
            self._records = [r for r in self._records if r.get("account") != account]
            try:
                self._save()
            except Exception as exc:
                _pp().logger.warning("[PlayProxy] 保存播放副本登记失败: %s", exc)
            return mine

    def all(self):
        with self._lock:
            return list(self._records)


class EmbyClient:
    def __init__(self, host: str, api_key: str):
        self.host = host.rstrip("/")
        self.api_key = api_key

    def item_media_sources(self, item_id: str, media_source_id: str = "") -> list[tuple[str, str]]:
        """返回 item 的候选 (media_source_id, path) 有序列表，优先匹配指定 media_source_id。"""
        try:
            # 注意：Emby 4.10 对 GET /Items/{id} 会 404，必须用 Ids= 查询形式
            resp = _pp()._http_get(
                f"{self.host}/emby/Items",
                params={"Ids": item_id, "api_key": self.api_key, "Fields": "Path,MediaSources"},
                timeout=10,
            )
            resp.raise_for_status()
            items = (resp.json() or {}).get("Items") or []
            data = items[0] if items else {}
        except Exception as exc:
            _pp().logger.warning("[PlayProxy] Emby 取 item %s 失败: %s", item_id, exc)
            return []
        if not data:
            _pp().logger.warning("[PlayProxy] Emby 上不存在 item %s", item_id)
            return []
        path = str(data.get("Path") or "").strip()
        media_sources = data.get("MediaSources") or []
        all_pairs: list[tuple[str, str]] = []
        seen_paths: set[str] = set()

        def _append(ms_id: str, raw_path: str, *, front: bool = False) -> None:
            cleaned = str(raw_path or "").strip()
            if not cleaned:
                return
            norm = cleaned.replace("\\", "/")
            if norm in seen_paths:
                return
            seen_paths.add(norm)
            pair = (str(ms_id or "").strip(), cleaned)
            if front:
                all_pairs.insert(0, pair)
            else:
                all_pairs.append(pair)

        preferred: tuple[str, str] | None = None
        wanted = str(media_source_id or "").strip().lower()
        for s in media_sources:
            if not isinstance(s, dict):
                continue
            ms_id = str(s.get("Id") or "").strip()
            ms_path = str(s.get("Path") or "").strip()
            if not ms_path:
                continue
            if wanted and ms_id.lower() == wanted and preferred is None:
                preferred = (ms_id, ms_path)
            _append(ms_id, ms_path)

        if wanted and preferred is None:
            # 分组版本：客户端把所选版本的 msid（形如 mediasource_<版本itemId>）挂在主版本 item URL 上
            m = re.search(r"(\d+)$", str(media_source_id))
            alt_id = m.group(1) if m else ""
            if alt_id and alt_id != str(item_id):
                alt_path = self.item_path(alt_id)
                if alt_path:
                    _pp().logger.info("[PlayProxy] item %s 按 MediaSourceId=%s 落到分组版本 item %s: %s",
                                      item_id, media_source_id, alt_id, alt_path)
                    _append(str(media_source_id).strip(), alt_path, front=True)
                    preferred = (str(media_source_id).strip(), alt_path)

        # 非 .strm 条目若顶层 Path 不在 MediaSources 中，补充作为末尾候选
        if path and not path.lower().endswith(".strm"):
            _append("", path)

        if preferred is not None:
            pref_norm = preferred[1].replace("\\", "/")
            all_pairs.sort(key=lambda pair: 0 if pair[1].replace("\\", "/") == pref_norm else 1)
        return all_pairs

    def item_path(self, item_id: str, media_source_id: str = ""):
        pairs = self.item_media_sources(item_id, media_source_id)
        if not pairs:
            return None
        if media_source_id:
            wanted = str(media_source_id).strip().lower()
            first_id, first_path = pairs[0]
            if first_id.lower() == wanted:
                _pp().logger.info("[PlayProxy] item %s 按 MediaSourceId=%s 选版本: %s",
                                  item_id, media_source_id, first_path)
                return first_path
            _pp().logger.info("[PlayProxy] item %s 未匹配到 MediaSourceId=%s，回退默认源",
                              item_id, media_source_id)
        return pairs[0][1]


class PlayAccessLog:
    """播放访问记录：谁在什么时间通过哪个入口播放了什么。

    落盘 JSON 环形缓冲（最新在前），同 入口+token+item 在时间窗内合并计数，
    避免播放器 Range 请求刷屏。
    """

    def __init__(self, path: str = _pp().PLAY_ACCESS_FILE, max_entries: int = _pp()._PLAY_ACCESS_MAX):
        self._path = path
        self._max = max_entries
        self._lock = threading.Lock()
        self._records = None  # 惰性加载

    def _load(self):
        if self._records is not None:
            return
        self._records = []
        try:
            if os.path.isfile(self._path):
                with open(self._path, encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, list):
                    self._records = data[: self._max]
        except Exception:
            self._records = []

    def _save(self):
        try:
            _pp()._atomic_write_json(self._path, self._records, indent=1)
        except Exception as exc:
            _pp().logger.debug("[PlayProxy] 访问记录落盘失败: %s", exc)

    def record(self, entry: str, token: str, user: str, ua: str, ip: str,
               item_id: str, item_name: str, action: str, account: str = ""):
        now = _pp().time.time()
        with self._lock:
            self._load()
            # 用户识别有延迟（Emby 会话注册晚于首个播放请求），
            # 一旦某令牌解析出用户名，回填同入口同令牌的旧「未识别」记录
            if user and token:
                for old in self._records:
                    if old.get("entry") == entry and old.get("token") == token \
                            and not old.get("user"):
                        old["user"] = user
            # 时间窗内同 入口+(token或已识别用户)+item+IP 合并（IP 区分同令牌/无令牌的不同客户端）
            for rec in self._records:
                same_actor = (
                    rec.get("token") == token
                    or (bool(user) and str(rec.get("user") or "").strip().lower() == user.strip().lower())
                )
                if (rec.get("entry") == entry and same_actor
                        and rec.get("item_id") == item_id and rec.get("ip") == ip
                        and now - float(rec.get("ts") or 0) <= _pp()._PLAY_ACCESS_DEDUP_SECONDS):
                    rec["ts"] = now
                    rec["count"] = int(rec.get("count") or 1) + 1
                    rec["action"] = action
                    if account:
                        rec["account"] = account
                    if user and not rec.get("user"):
                        rec["user"] = user
                    if item_name and not rec.get("item_name"):
                        rec["item_name"] = item_name
                    self._records.insert(0, self._records.pop(self._records.index(rec)))
                    self._save()
                    return
            self._records.insert(0, {
                "ts": now, "entry": entry, "user": user or "", "ua": ua or "",
                "ip": ip or "", "item_id": item_id or "", "item_name": item_name or "",
                "action": action, "account": account or "", "count": 1, "token": token or "",
            })
            del self._records[self._max:]
            self._save()

    def recent(self, limit: int = 100) -> list:
        with self._lock:
            self._load()
            out = []
            for rec in self._records[: max(1, int(limit))]:
                r = {k: v for k, v in rec.items() if k != "token"}
                out.append(r)
            return out

__all__ = [
    "EmbyClient",
    "PlayAccessLog",
    "PlayAccount115",
    "PlayAccount123",
    "PlayAccountGuangya",
    "PlayCopyRegistry",
    "_DirCidStore",
    "_TTLCache",
]
