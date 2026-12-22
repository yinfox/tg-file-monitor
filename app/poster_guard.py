"""Conservative, persistent request protection for automatic poster completion."""
import json
import os
import re
import tempfile
import time
from contextvars import ContextVar

POLICY_FIELDS = {
    'item_interval_seconds': (30, 0, 3600, '媒体处理间隔（秒）'),
    'frame_interval_seconds': (30, 0, 60, '截帧请求间隔（秒）'),
    'metadata_interval_seconds': (2, 0, 30, '媒体查询间隔（秒）'),
    'max_frames': (1, 1, 10, '单媒体截帧尝试上限'),
    'cooldown_minutes': (60, 1, 1440, '405/429 初始冷却（分钟）'),
    'max_cooldown_minutes': (1440, 1, 10080, '最大冷却（分钟）'),
    'backoff_multiplier': (2, 1, 5, '重复受限冷却倍数'),
    'item_failure_minutes': (360, 0, 10080, '失败媒体跳过（分钟）'),
    'failure_threshold': (3, 1, 100, '连续失败暂停阈值'),
    'failure_pause_minutes': (15, 1, 1440, '连续失败暂停（分钟）'),
}


def normalize_poster_policy(raw=None):
    raw = raw if isinstance(raw, dict) else {}
    result = {}
    for key, (default, lower, upper, _) in POLICY_FIELDS.items():
        try:
            result[key] = max(lower, min(upper, int(raw.get(key, default))))
        except (TypeError, ValueError, OverflowError):
            result[key] = default
    result['max_cooldown_minutes'] = max(result['cooldown_minutes'], result['max_cooldown_minutes'])
    return result


ACTIVE_POSTER_GUARD = ContextVar('active_poster_guard', default=None)


class PosterPaused(Exception):
    pass


class PosterWait(PosterPaused):
    pass


class PosterGuard:
    def __init__(self, path, stop_event, clock=time.time, *, policy=None, mode="auto"):
        self.path, self.stop_event, self.clock = path, stop_event, clock
        self.policy = normalize_poster_policy(policy)
        self.mode = mode
        self.retry_at = 0
        self.summary = dict(scanned=0, candidates=0, succeeded=0, failed=0, skipped=0)
        try:
            with open(path, encoding='utf-8') as stream:
                self.state = json.load(stream)
            if not isinstance(self.state, dict):
                raise ValueError('invalid guard state')
        except FileNotFoundError:
            self.state = {}
        except (ValueError, OSError) as exc:
            raise PosterPaused('海报保护状态无法读取，已暂停自动补全') from exc
        self.state.setdefault('items', {})
        self.consecutive_failures = int(self.state.get("consecutive_failures", 0))
        self.frames = 0

    def save(self):
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        fd, temporary = tempfile.mkstemp(dir=os.path.dirname(self.path), prefix='.poster-guard-')
        try:
            with os.fdopen(fd, 'w', encoding='utf-8') as stream:
                json.dump(self.state, stream, ensure_ascii=False)
            os.replace(temporary, self.path)
        finally:
            if os.path.exists(temporary):
                os.unlink(temporary)

    def ready(self):
        until = float(self.state.get('blocked_until', 0))
        if until > self.clock():
            raise PosterPaused(f"海报补全保护中，{time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(until))} 后可重试")
        if self.stop_event.is_set():
            raise PosterPaused('海报补全已停止')

    def pace(self, kind, seconds):
        self.ready()
        delay = max(0, float(self.state.get(kind, 0)) - self.clock())
        if delay and self.stop_event.wait(delay):
            raise PosterPaused('海报补全已停止')
        self.ready()
        if seconds <= 0 and float(self.state.get(kind, 0)) <= self.clock():
            return
        self.state[kind] = self.clock() + seconds
        self.save()

    def before_item(self, item_id):
        self.ready()
        if float(self.state['items'].get(str(item_id), 0)) > self.clock():
            self.summary['skipped'] += 1
            return False
        self.reserve_item()
        self.frames = 0
        return True

    def reserve_item(self):
        self.ready()
        until = float(self.state.get('next_item_at', 0))
        if self.mode == 'manual' and until > self.clock():
            self.retry_at = until
            raise PosterWait('正在等待海报处理间隔')
        self.pace('next_item_at', self.policy['item_interval_seconds'])

    def before_frame(self):
        self.ready()
        if self.frames >= self.policy['max_frames']:
            return False
        self.pace('next_frame_at', self.policy['frame_interval_seconds'])
        self.frames += 1
        return True

    def inspect(self, error):
        # A 405 is a stop signal, not proof of either account banning or expiry.
        if re.search(
            r'(?:http(?:/\d\.\d)?\s*(?:error\s*)?|server\s+returned\s+|status[\s:=]+|code[\s:=]+)(405|429)(?!\d)|\b(405|429)\s+(?:method not allowed|too many requests)\b|too many requests|访问频繁|请求频繁|频繁操作|风控',
            str(error or ''),
            re.I,
        ):
            strikes = min(16, int(self.state.get('strikes', 0)) + 1)
            self.state['strikes'] = strikes
            self.state['blocked_until'] = self.clock() + 60 * min(self.policy['max_cooldown_minutes'], self.policy['cooldown_minutes'] * self.policy['backoff_multiplier'] ** (strikes - 1))
            self.save()
            raise PosterPaused('检测到 405/429 或访问限制，已停止本轮海报补全并进入冷却')

    def finish_item(self, item_id, error='', *, terminal=False):
        self.inspect(error)
        if error and not terminal:
            self.state['items'][str(item_id)] = self.clock() + self.policy['item_failure_minutes'] * 60
            self.consecutive_failures += 1
        else:
            self.state['items'].pop(str(item_id), None)
            self.consecutive_failures = 0
            if not error:
                self.state['strikes'] = 0
        self.state['items'] = {key: until for key, until in self.state['items'].items() if until > self.clock()}
        self.state['consecutive_failures'] = self.consecutive_failures
        if self.consecutive_failures >= self.policy['failure_threshold']:
            self.state['consecutive_failures'] = 0
            self.state['blocked_until'] = self.clock() + self.policy['failure_pause_minutes'] * 60
            self.save()
            raise PosterPaused(f"连续 {self.policy['failure_threshold']} 个媒体处理失败，已暂停 {self.policy['failure_pause_minutes']} 分钟")
        self.save()
