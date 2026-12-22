"""Telegram Bot 消息分发与交互流程服务层。

从 ``app/bot_monitor.py`` 庞大的 ``main()`` 与 ``message_handler()`` 拆解而来，
各处理阶段通过 ``bm_mod`` 动态读取依赖符号与客户端工厂，保证测试 ``patch.object(bot_monitor, ...)``
的完全兼容。
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Set, Tuple


def save_runtime_config(bm_mod: Any, cfg: dict) -> bool:
    try:
        with open(bm_mod.CONFIG_FILE, 'w', encoding='utf-8') as f:
            json.dump(cfg, f, indent=4, ensure_ascii=False)
        return True
    except Exception as e:
        bm_mod.downloader.log(f"保存配置失败: {e}", "error")
        return False


def ensure_downloader_config(cfg: dict) -> dict:
    if not isinstance(cfg, dict):
        cfg = {}
    downloader_cfg = cfg.get('downloader')
    if not isinstance(downloader_cfg, dict):
        downloader_cfg = {}
        cfg['downloader'] = downloader_cfg
    return downloader_cfg


def quality_mode_label(mode: str) -> str:
    labels = {
        'super_fast_720p': '超快 720p',
        'fast_compatible': '快速兼容 1080p',
        'balanced_hd': '均衡高清',
        'ultra_quality': '超清优先',
    }
    return labels.get(mode, mode or '未设置')


def upload_mode_label(mode: str) -> str:
    labels = {
        'transcode': '兼容转码上传',
        'original': '原码直传',
        'document': '原码文件发送',
    }
    return labels.get(mode, mode or '未设置')


def build_download_settings_text(bm_mod: Any, cfg: dict) -> str:
    downloader_cfg = ensure_downloader_config(cfg)
    default_path = (downloader_cfg.get('default_path') or '').strip() or os.path.join(bm_mod.BASE_DIR, 'downloads')
    general_mode = bm_mod.normalize_quality_mode(
        downloader_cfg.get('quality_mode', 'balanced_hd'),
        default='balanced_hd',
    )
    yt_mode = bm_mod.normalize_quality_mode(
        downloader_cfg.get('youtube_quality_mode', 'ultra_quality'),
        default='ultra_quality',
    )
    upload_mode = bm_mod.normalize_upload_mode(
        downloader_cfg.get('upload_mode', 'transcode'),
        default='transcode',
    )
    return (
        "⚙️ **下载设置**\n"
        f"- 下载目录: `{default_path}`\n"
        f"- 通用画质(非YouTube): `{general_mode}` ({quality_mode_label(general_mode)})\n"
        f"- YouTube画质覆盖: `{yt_mode}` ({quality_mode_label(yt_mode)})\n\n"
        f"- 上传策略: `{upload_mode}` ({upload_mode_label(upload_mode)})\n\n"
        "点击按钮可直接修改。"
    )


def build_download_settings_buttons(types_mod: Any) -> list:
    btn = types_mod.KeyboardButtonCallback
    return [
        [btn("YT: 超快720p", data=b'dl_yt_super_fast_720p'), btn("YT: 快速1080p", data=b'dl_yt_fast_compatible')],
        [btn("YT: 均衡高清", data=b'dl_yt_balanced_hd'), btn("YT: 超清优先", data=b'dl_yt_ultra_quality')],
        [btn("通用: 超快720p", data=b'dl_general_super_fast_720p'), btn("通用: 均衡高清", data=b'dl_general_balanced_hd')],
        [btn("通用: 快速1080p", data=b'dl_general_fast_compatible'), btn("通用: 超清优先", data=b'dl_general_ultra_quality')],
        [btn("设置下载目录", data=b'dl_set_path'), btn("刷新设置", data=b'dl_settings')],
        [btn("上传: 兼容转码", data=b'dl_upload_transcode'), btn("上传: 原码直传", data=b'dl_upload_original')],
        [btn("上传: 原码文件发送", data=b'dl_upload_document')],
    ]


def locate_cookies_file(bm_mod: Any, cfg: dict) -> Tuple[Optional[str], List[str]]:
    configured = (cfg.get('downloader', {}) or {}).get('cookies_file')
    candidates: List[str] = []
    if configured:
        candidates.append(os.path.abspath(os.path.expanduser(configured)))
    candidates.append(os.path.join(bm_mod.CONFIG_DIR, 'cookies.txt'))
    candidates.append(os.path.abspath('cookies.txt'))

    seen: Set[str] = set()
    paths: List[str] = []
    for p in candidates:
        if p and p not in seen:
            seen.add(p)
            paths.append(p)

    for p in paths:
        if os.path.exists(p):
            return p, paths
    return None, paths


def inspect_cookies_file(bm_mod: Any, path: str) -> Dict[str, object]:
    now_ts = int(time.time())
    total_lines = 0
    valid_lines = 0
    malformed_lines = 0
    expired_lines = 0
    domains: Set[str] = set()
    cookie_names: Set[str] = set()

    with open(path, 'r', encoding='utf-8', errors='ignore') as f:
        for raw in f:
            line = (raw or '').strip()
            if not bm_mod._is_netscape_cookie_data_line(line):
                continue

            total_lines += 1
            parts = line.split('\t')
            if len(parts) < 7:
                malformed_lines += 1
                continue

            valid_lines += 1
            domain = bm_mod._normalize_cookie_domain_for_merge(parts[0])
            name = (parts[5] or '').strip()
            expires = (parts[4] or '').strip()

            if domain:
                domains.add(domain)
            if name:
                cookie_names.add(name)

            try:
                exp_ts = int(expires)
                if exp_ts > 0 and exp_ts < now_ts:
                    expired_lines += 1
            except Exception:
                pass

    yt_domains = {d for d in domains if 'youtube.com' in d or 'youtu.be' in d}
    google_domains = {d for d in domains if 'google.com' in d}
    key_login_cookies = {
        'SID', 'HSID', 'SSID', 'APISID', 'SAPISID',
        '__Secure-1PSID', '__Secure-3PSID', 'LOGIN_INFO',
    }
    present_key = sorted(key_login_cookies.intersection(cookie_names))

    return {
        'total_lines': total_lines,
        'valid_lines': valid_lines,
        'malformed_lines': malformed_lines,
        'expired_lines': expired_lines,
        'domains': domains,
        'yt_domains': yt_domains,
        'google_domains': google_domains,
        'cookie_names': cookie_names,
        'present_key': present_key,
    }


def build_cookies_status_text(bm_mod: Any, cfg: dict) -> str:
    found, _ = locate_cookies_file(bm_mod, cfg)
    if not found:
        return (
            "🍪 **Cookies 状态**\n"
            "- 状态: 未找到 cookies 文件\n"
            "- 建议: 发送 `/start` -> 点击 `🍪 更新 Cookies` 上传 `cookies.txt`"
        )

    try:
        st = os.stat(found)
        size_kb = st.st_size / 1024
        mtime = datetime.fromtimestamp(st.st_mtime).strftime('%Y-%m-%d %H:%M:%S')
    except Exception:
        size_kb = 0
        mtime = '未知'

    hint = "✅ 文件存在，可用于下载测试"
    if size_kb < 1:
        hint = "⚠️ 文件过小，可能不是有效导出的 Cookies"

    return (
        "🍪 **Cookies 状态**\n"
        f"- 路径: `{found}`\n"
        f"- 大小: `{size_kb:.1f} KB`\n"
        f"- 修改时间: `{mtime}`\n"
        f"- 检查结果: {hint}"
    )


def build_cookies_check_text(bm_mod: Any, cfg: dict) -> str:
    found, searched_paths = locate_cookies_file(bm_mod, cfg)
    if not found:
        searched = '\n'.join([f"  - `{p}`" for p in searched_paths]) or "  - (无)"
        return (
            "🍪 **Cookies 深度检查**\n"
            "- 结果: 未找到 cookies 文件\n"
            "- 已检查路径:\n"
            f"{searched}\n"
            "- 建议: 发送 `/start` -> 点击 `🍪 更新 Cookies` 上传最新 `cookies.txt`"
        )

    try:
        st = os.stat(found)
        info = inspect_cookies_file(bm_mod, found)
    except Exception as e:
        return (
            "🍪 **Cookies 深度检查**\n"
            f"- 路径: `{found}`\n"
            f"- 结果: 读取失败 `{e}`"
        )

    valid_lines = int(info['valid_lines'])
    malformed_lines = int(info['malformed_lines'])
    expired_lines = int(info['expired_lines'])
    yt_domains = sorted(list(info['yt_domains']))
    google_domains = sorted(list(info['google_domains']))
    present_key = info['present_key']

    verdict = "✅ 基本可用"
    if valid_lines == 0:
        verdict = "❌ 无有效 Netscape Cookie 记录"
    elif not yt_domains and not google_domains:
        verdict = "⚠️ 缺少 YouTube/Google 域名记录"
    elif len(present_key) < 2:
        verdict = "⚠️ 登录态关键信息偏少，可能仍会触发风控"

    return (
        "🍪 **Cookies 深度检查**\n"
        f"- 路径: `{found}`\n"
        f"- 文件大小: `{st.st_size / 1024:.1f} KB`\n"
        f"- 有效记录: `{valid_lines}`\n"
        f"- 格式异常行: `{malformed_lines}`\n"
        f"- 已过期记录: `{expired_lines}`\n"
        f"- YouTube域: `{len(yt_domains)}`\n"
        f"- Google域: `{len(google_domains)}`\n"
        f"- 关键登录Cookie: `{', '.join(present_key) if present_key else '未检测到'}`\n"
        f"- 结论: {verdict}\n"
        "- 提示: 若仍下载失败，请在浏览器保持登录后重新导出 cookies。"
    )


def has_strong_youtube_cookies(bm_mod: Any, cfg: dict) -> bool:
    found, _ = locate_cookies_file(bm_mod, cfg)
    if not found:
        return False
    try:
        info = inspect_cookies_file(bm_mod, found)
    except Exception:
        return False

    yt_domains = set(info.get('yt_domains') or [])
    google_domains = set(info.get('google_domains') or [])
    present_key = set(info.get('present_key') or [])
    return bool(yt_domains or google_domains) and len(present_key) >= 2


def _looks_like_cookie_text(text: str) -> bool:
    if text.startswith("# Netscape"):
        return True
    if len(text) > 50 and ("\t" in text or "    " in text):
        if "TRUE" in text or "FALSE" in text or ".instagram.com" in text or ".youtube.com" in text or "google.com" in text:
            return True
    if len(text) > 50 and ';' in text and '=' in text and ("instagram.com" in text or "youtube.com" in text or "Cookie:" in text):
        return True
    return False


def _sanitize_cookie_text(bm_mod: Any, text: str) -> str:
    sanitized_lines = []
    for raw in text.strip().splitlines():
        line = raw.strip()
        if not bm_mod._is_netscape_cookie_data_line(line):
            sanitized_lines.append(line)
            continue
        if '\t' in line or (';' in line and '=' in line):
            sanitized_lines.append(line)
            continue
        parts = line.split()
        if len(parts) >= 6 and parts[1].upper() in ('TRUE', 'FALSE') and parts[3].upper() in ('TRUE', 'FALSE'):
            fixed_line = "\t".join(parts[:6])
            fixed_line += ("\t" + " ".join(parts[6:])) if len(parts) > 6 else "\t"
            sanitized_lines.append(fixed_line)
        else:
            sanitized_lines.append(line)
    return '\n'.join(sanitized_lines)


def _merge_temp_cookies_text(bm_mod: Any, content: str, prefix: str) -> Tuple[bool, str]:
    temp_path = os.path.join(bm_mod.CONFIG_DIR, f'{prefix}_{int(time.time())}.txt')
    with open(temp_path, 'w', encoding='utf-8') as f:
        f.write(content)
    try:
        cookies_path = os.path.join(bm_mod.CONFIG_DIR, 'cookies.txt')
        return bm_mod.merge_cookies_logic(cookies_path, temp_path)
    finally:
        if os.path.exists(temp_path):
            os.remove(temp_path)


async def handle_cookie_text_or_file(
    bm_mod: Any,
    event: Any,
    text: str,
    sender_id: int,
    waiting_for_cookies: Set[int],
) -> bool:
    if _looks_like_cookie_text(text):
        try:
            success, msg = _merge_temp_cookies_text(
                bm_mod, _sanitize_cookie_text(bm_mod, text), 'temp_cookies_text'
            )
            if success:
                await event.reply(f"✅ Cookies 合并成功！\n{msg}")
                bm_mod.downloader.log(f"Merged cookies from text message by user {sender_id}")
            else:
                await event.reply(f"❌ Cookies 合并失败: {msg}")
            waiting_for_cookies.discard(sender_id)
        except Exception as e:
            bm_mod.downloader.log(f"Failed to process text cookies: {e}", "error")
            await event.reply(f"❌ 处理失败: {e}")
        return True

    if sender_id not in waiting_for_cookies:
        return False

    if event.file:
        file_name = event.file.name or "unknown_file"
        await event.reply("收到文件，正在处理...")
        temp_file_path = os.path.join(bm_mod.CONFIG_DIR, f'temp_cookies_file_{int(time.time())}_{file_name}')
        try:
            await event.download_media(file=temp_file_path)
            cookies_path = os.path.join(bm_mod.CONFIG_DIR, 'cookies.txt')
            success, msg = bm_mod.merge_cookies_logic(cookies_path, temp_file_path)
            if success:
                await event.reply(f"✅ Cookies 文件合并成功！\n{msg}\n文件: {cookies_path}")
                bm_mod.downloader.log(f"Merged cookies from file by user {sender_id}")
                waiting_for_cookies.discard(sender_id)
            else:
                await event.reply(f"❌ Cookies 合并失败: {msg}")
        except Exception as e:
            bm_mod.downloader.log(f"Failed to process cookies file: {e}", "error")
            await event.reply(f"❌ 处理失败: {e}")
        finally:
            if os.path.exists(temp_file_path):
                os.remove(temp_file_path)
        return True

    if text and not text.startswith('/'):
        try:
            success, msg = _merge_temp_cookies_text(bm_mod, text, 'temp_cookies_text_force')
            if success:
                await event.reply(f"✅ (交互模式) Cookies 合并成功！\n{msg}")
                waiting_for_cookies.discard(sender_id)
            else:
                await event.reply(f"❌ 无法识别有效的 Cookies 格式 (JSON/Netscape/Header)。\n错误: {msg}")
        except Exception as e:
            await event.reply(f"❌ 保存失败: {e}")
        return True

    await event.reply("请发送 `cookies.txt` 文件或粘贴 Cookies 内容。\n发送 /cancel 取消。")
    return True


async def handle_download_path_input(
    bm_mod: Any,
    event: Any,
    text: str,
    sender_id: int,
    waiting_for_download_path: Set[int],
) -> bool:
    if sender_id not in waiting_for_download_path:
        return False

    new_path = (text or '').strip()
    if not new_path:
        await event.reply("❌ 路径不能为空，请重新发送。")
        return True
    if not os.path.isabs(new_path):
        await event.reply("❌ 请输入绝对路径，例如：`/app/downloads`")
        return True

    try:
        os.makedirs(new_path, exist_ok=True)
        test_file = os.path.join(new_path, '.write_test')
        with open(test_file, 'w', encoding='utf-8') as f:
            f.write('ok')
        os.remove(test_file)
    except Exception as e:
        await event.reply(f"❌ 目录不可写: `{new_path}`\n原因: `{e}`")
        return True

    cfg = bm_mod.load_config()
    downloader_cfg = ensure_downloader_config(cfg)
    downloader_cfg['default_path'] = new_path
    if save_runtime_config(bm_mod, cfg):
        waiting_for_download_path.discard(sender_id)
        await event.reply(
            "✅ 下载目录已更新。\n" + build_download_settings_text(bm_mod, cfg),
            buttons=build_download_settings_buttons(bm_mod.types),
        )
    else:
        await event.reply("❌ 保存失败，请稍后重试。")
    return True


def _parse_selection_ids(text: str, items: list) -> List[str]:
    selection_text = (text or '').strip().lower()
    if selection_text in ('all', '全部'):
        return [item.get('id') for item in items if item.get('id')]
    tokens = [t for t in re.split(r'[,\s]+', selection_text) if t]
    selected_ids: List[str] = []
    for token in tokens:
        if token.isdigit():
            idx = int(token)
            if 1 <= idx <= len(items):
                selected_ids.append(items[idx - 1].get('id'))
            else:
                selected_ids.append(token)
        else:
            selected_ids.append(token)
    return [i for i in selected_ids if i]


def _get_115_client_for_account(bm_mod: Any, config: dict, account: str):
    if account == 'secondary':
        return bm_mod.get_115_secondary_client(config)
    return bm_mod.get_115_client(config)


async def handle_guangya_share_flow(
    bm_mod: Any,
    event: Any,
    text: str,
    config: dict,
    sender_id: int,
) -> bool:
    if sender_id in bm_mod.PENDING_GUANGYA_SHARE:
        pending = bm_mod.PENDING_GUANGYA_SHARE.get(sender_id) or {}
        items = pending.get('items') or []
        link = pending.get('link') or ''
        if not items or not link:
            bm_mod.PENDING_GUANGYA_SHARE.pop(sender_id, None)
        else:
            selected_ids = _parse_selection_ids(text, items)
            if not selected_ids:
                await event.reply("❌ 未识别到有效序号或文件ID，请重新回复。")
                return True

            client_guangya, err_msg = bm_mod.get_guangya_client(config)
            if not client_guangya:
                await event.reply(f"❌ 光鸭转存失败: {err_msg}")
                return True

            target_cid = pending.get('target_cid') or ''
            if not target_cid:
                target_cid, target_err = bm_mod._resolve_guangya_target_cid(client_guangya, text, config)
                if target_err:
                    await event.reply(f"❌ {target_err}")
                    return True
            if not target_cid:
                await event.reply("❌ 需要指定光鸭目标目录，例如：`cid=123456`、`gy=123456` 或 `gypath=影视/国产剧`")
                return True

            bm_mod.PENDING_GUANGYA_SHARE.pop(sender_id, None)
            await event.reply("收到选择，开始转存到光鸭...")
            transfer_config = dict(config)
            if 'guangya_use_message_title' in pending:
                transfer_config['guangya_use_message_title'] = pending['guangya_use_message_title']
            try:
                result = await bm_mod._receive_guangya_share_link_with_timeout(
                    client_guangya,
                    transfer_config,
                    link,
                    target_cid=target_cid,
                    file_ids=selected_ids,
                    accept_all=False,
                    folder_name=pending.get('folder_name') or '',
                )
            except Exception as exc:
                result = {'success': False, 'message': str(exc)}
            bm_mod._log_bot_share_transfer_result(
                result,
                link,
                target_cid=result.get('target_cid') or target_cid,
                items=items,
                selected_ids=selected_ids,
                fallback_content="光鸭分享选择转存",
                source="telegram_bot_guangya",
                source_label="Telegram Bot 光鸭转存",
                source_detail="手动选择条目",
                cloud="光鸭",
                movie_title=pending.get("movie_title") or "",
            )
            await _reply_guangya_result(bm_mod, event, result)
            return True

    guangya_share_link = bm_mod._extract_guangya_share_link_from_message(event.message)
    if not guangya_share_link:
        return False

    message_title = bm_mod._transfer_log_title_from_message_text(text, guangya_share_link)
    title_naming_enabled = bm_mod._guangya_title_naming_enabled(config, event.message)
    folder_name = bm_mod._extract_guangya_folder_name(text) if title_naming_enabled else ''
    client_guangya, err_msg = bm_mod.get_guangya_client(config)
    if not client_guangya:
        await event.reply(f"❌ 光鸭转存失败: {err_msg}")
        return True

    target_cid, target_err = bm_mod._resolve_guangya_target_cid(client_guangya, text, config)
    if target_err:
        await event.reply(f"❌ {target_err}")
        return True
    if not target_cid:
        await event.reply("❌ 请在消息中带上光鸭目标目录，例如：`cid=123456`、`gy=123456` 或 `gypath=影视/国产剧`")
        return True

    await event.reply("收到光鸭分享链接，正在转存...")
    result = await bm_mod._receive_guangya_share_link_auto_all(
        client_guangya,
        {**config, 'guangya_use_message_title': title_naming_enabled},
        guangya_share_link,
        target_cid=target_cid,
        folder_name=folder_name,
    )
    if result.get('need_select'):
        items = result.get('items') or []
        if items:
            bm_mod._store_pending_share(
                bm_mod.PENDING_GUANGYA_SHARE,
                sender_id,
                {
                    'link': guangya_share_link,
                    'items': items,
                    'target_cid': target_cid,
                    'movie_title': message_title,
                    'folder_name': folder_name,
                    'guangya_use_message_title': title_naming_enabled,
                },
            )
            await event.reply(
                "光鸭分享链接包含多个项目，请回复序号或发送 “all/全部”\n\n"
                + bm_mod._format_cloud_items(items)
            )
        else:
            await event.reply("❌ 解析光鸭分享内容失败，未获取到文件列表。")
        return True

    bm_mod._log_bot_share_transfer_result(
        result,
        guangya_share_link,
        target_cid=result.get('target_cid') or target_cid,
        fallback_content="光鸭分享转存",
        source="telegram_bot_guangya",
        source_label="Telegram Bot 光鸭转存",
        cloud="光鸭",
        movie_title=message_title,
    )
    await _reply_guangya_result(bm_mod, event, result)
    return True


async def _reply_guangya_result(bm_mod: Any, event: Any, result: dict) -> None:
    if result.get('success'):
        folder = result.get('folder_name')
        lines = ["✅ 光鸭转存完成" + (f"\n文件夹：{folder}" if folder else "")]
        rename_line = bm_mod._format_guangya_rename_line(result)
        if rename_line:
            lines.append(rename_line)
        await event.reply("\n".join(lines), parse_mode=None)
    else:
        await event.reply(f"❌ 光鸭转存失败: {result.get('message') or '未知错误'}")


async def handle_115_share_flow(
    bm_mod: Any,
    event: Any,
    text: str,
    config: dict,
    sender_id: int,
) -> bool:
    if sender_id in bm_mod.PENDING_115_SHARE:
        pending = bm_mod.PENDING_115_SHARE.get(sender_id) or {}
        items = pending.get('items') or []
        link = pending.get('link') or ''
        if not items or not link:
            bm_mod.PENDING_115_SHARE.pop(sender_id, None)
        else:
            selected_ids = _parse_selection_ids(text, items)
            if not selected_ids:
                await event.reply("❌ 未识别到有效序号或文件ID，请重新回复。")
                return True

            pending_account = pending.get('account') or 'primary'
            reply_route_token = bm_mod._extract_115_cid_token(text)
            if reply_route_token:
                pending_account = bm_mod._route_token_preferred_account(reply_route_token, config, pending_account)
            target_cid = (
                bm_mod._extract_115_target_cid(text, config, event.message, pending_account)
                or pending.get('target_cid')
                or ''
            )
            if not target_cid:
                await event.reply("❌ 需要指定目标 CID，例如：`cid=123456`")
                return True

            client_115, err_msg = _get_115_client_for_account(bm_mod, config, pending_account)
            if not client_115:
                await event.reply(f"❌ 115 转存失败: {err_msg}")
                return True

            bm_mod.PENDING_115_SHARE.pop(sender_id, None)
            await event.reply("收到选择，开始转存...")
            try:
                result = await bm_mod._receive_115_share_link_with_timeout(
                    client_115,
                    config,
                    link,
                    target_cid=target_cid,
                    file_ids=selected_ids,
                    accept_all=False,
                    share_folder_clean_override=bm_mod._forwarded_channel_share_folder_clean(config, getattr(event, 'message', None)),
                )
            except Exception as exc:
                result = {'success': False, 'message': str(exc)}
            bm_mod._log_bot_share_transfer_result(
                result,
                link,
                target_cid=target_cid,
                items=items,
                selected_ids=selected_ids,
                fallback_content=pending.get("fallback_content") or "115 分享选择转存",
                source=pending.get("source") or "telegram_bot_115",
                source_label=pending.get("source_label") or "Telegram Bot 115 转存",
                source_detail=pending.get("source_detail") or "手动选择条目",
                cloud="115",
                movie_title=pending.get("movie_title") or "",
            )
            resolve_note = pending.get("source_detail") or ""
            base_line = "✅ 转存完成" if result.get('success') else f"❌ 转存失败: {result.get('message') or '未知错误'}"
            feedback_lines = bm_mod._append_hdhive_unlock_points_feedback([base_line], resolve_note)
            await event.reply("\n".join(feedback_lines))
            return True

    share_link = bm_mod._extract_115_share_link_from_message(event.message)
    if not share_link:
        return False

    message_title = bm_mod._transfer_log_title_from_message_text(text, share_link)
    share_route_token = bm_mod._extract_115_cid_token(text) or bm_mod._forwarded_channel_offline_cid_raw(
        config, event.message
    )
    share_account = bm_mod._route_token_preferred_account(share_route_token, config, 'primary')
    target_cid = bm_mod._extract_115_target_cid(text, config, event.message, share_account)
    if not target_cid:
        await event.reply("❌ 请在消息中带上目标目录 CID，例如：`cid=123456`")
        return True

    client_115, err_msg = _get_115_client_for_account(bm_mod, config, share_account)
    if not client_115:
        await event.reply(f"❌ 115 转存失败: {err_msg}")
        return True

    account_hint = "（副账号）" if share_account == 'secondary' else ""
    await event.reply(f"收到 115 分享链接，正在转存{account_hint}...")
    result = await bm_mod._receive_115_share_link_auto_all(
        client_115,
        config,
        share_link,
        target_cid=target_cid,
        share_folder_clean_override=bm_mod._forwarded_channel_share_folder_clean(config, getattr(event, 'message', None)),
    )
    if result.get('need_select'):
        items = result.get('items') or []
        if items:
            bm_mod._store_pending_share(
                bm_mod.PENDING_115_SHARE,
                sender_id,
                {
                    'link': share_link,
                    'items': items,
                    'target_cid': target_cid,
                    'account': share_account,
                    'source': 'telegram_bot_115',
                    'source_label': 'Telegram Bot 115 转存',
                    'fallback_content': '115 分享转存',
                    'movie_title': message_title,
                },
            )
            await event.reply(
                "分享链接包含多个项目，请回复序号或发送 “all/全部”\n\n"
                + bm_mod._format_115_items(items)
            )
        else:
            await event.reply("❌ 解析分享内容失败，未获取到文件列表。")
        return True

    bm_mod._log_bot_share_transfer_result(
        result,
        share_link,
        target_cid=target_cid,
        fallback_content="115 分享转存",
        source="telegram_bot_115",
        source_label="Telegram Bot 115 转存",
        cloud="115",
        movie_title=message_title,
    )
    if result.get('success'):
        await event.reply("✅ 转存完成")
    else:
        await event.reply(f"❌ 转存失败: {result.get('message') or '未知错误'}")
    return True


async def handle_lsp115_message(
    bm_mod: Any,
    event: Any,
    text: str,
    config: dict,
    sender_id: int,
) -> bool:
    lsp115_detail_urls = bm_mod._extract_lsp115_detail_urls_from_message(event.message)
    lsp115_resources = await bm_mod._resolve_lsp115_resource_links_from_message(event.message)
    if not lsp115_resources:
        try:
            origin_msg = await bm_mod._fetch_lsp115_forward_origin_message(event.client, event.message)
        except Exception:
            origin_msg = None
        if origin_msg is not None:
            origin_urls = bm_mod._extract_lsp115_detail_urls_from_message(origin_msg)
            origin_resources = await bm_mod._resolve_lsp115_resource_links_from_message(origin_msg)
            if origin_resources:
                bm_mod.downloader.log(
                    f"Lsp115 转发消息按钮丢失，已从原频道消息解析出 {len(origin_resources)} 个资源",
                    "info",
                )
                lsp115_resources = origin_resources
                lsp115_detail_urls = origin_urls + [u for u in lsp115_detail_urls if u not in origin_urls]

    lsp115_offline_links = [
        link for link, _, link_type in lsp115_resources if link_type in ('ed2k', 'magnet')
    ]
    if lsp115_offline_links:
        source_url = next((source for _, source, link_type in lsp115_resources if link_type in ('ed2k', 'magnet')), '')
        if await bm_mod._add_115_offline_links_reply(event, config, lsp115_offline_links, source_url=source_url):
            return True

    lsp115_link, lsp115_source_url, _ = next(
        ((link, source, link_type) for link, source, link_type in lsp115_resources if link_type == '115'),
        ('', '', ''),
    )
    if lsp115_link:
        message_title = bm_mod._transfer_log_title_from_message_text(text, lsp115_link, lsp115_source_url)
        lsp_route_token = bm_mod._extract_115_cid_token(text) or bm_mod._forwarded_channel_offline_cid_raw(
            config, event.message
        )
        lsp_account = bm_mod._route_token_preferred_account(lsp_route_token, config, 'primary')
        target_cid = bm_mod._extract_115_target_cid(text, config, event.message, lsp_account)
        client_115, err_msg = _get_115_client_for_account(bm_mod, config, lsp_account)
        if not client_115:
            await event.reply(
                "✅ 已解析 Lsp115 里的 115 链接:\n"
                f"{lsp115_link}\n\n"
                f"⚠️ 未自动转存：{err_msg}\n"
                "如需转存，请配置 115 Cookie 并发送 `cid=目标目录`。"
            )
            return True

        if not target_cid:
            await event.reply(
                "✅ 已解析 Lsp115 里的 115 链接:\n"
                f"{lsp115_link}\n\n"
                "⚠️ 未自动转存：请在消息中带上 `cid=目标目录`。"
            )
            return True

        await event.reply("检测到 Lsp115 资源，已解析 115 链接，正在转存...")
        result = await bm_mod._receive_115_share_link_auto_all(
            client_115,
            config,
            lsp115_link,
            target_cid=target_cid,
            share_folder_clean_override=bm_mod._forwarded_channel_share_folder_clean(config, getattr(event, 'message', None)),
        )
        if result.get('need_select'):
            items = result.get('items') or []
            if items:
                bm_mod._store_pending_share(
                    bm_mod.PENDING_115_SHARE,
                    sender_id,
                    {
                        'link': lsp115_link,
                        'items': items,
                        'target_cid': target_cid,
                        'account': lsp_account,
                        'source': 'telegram_bot_lsp115',
                        'source_label': 'Telegram Bot Lsp115 转存',
                        'source_detail': lsp115_source_url,
                        'fallback_content': 'Lsp115 资源转存',
                        'movie_title': message_title,
                    },
                )
                await event.reply(
                    "分享链接包含多个项目，请回复序号或发送 “all/全部”\n\n"
                    + bm_mod._format_115_items(items)
                )
            else:
                await event.reply("❌ 解析分享内容失败，未获取到文件列表。")
            return True

        bm_mod._log_bot_share_transfer_result(
            result,
            lsp115_link,
            target_cid=target_cid,
            fallback_content="Lsp115 资源转存",
            source="telegram_bot_lsp115",
            source_label="Telegram Bot Lsp115 转存",
            source_detail=lsp115_source_url,
            cloud="115",
            movie_title=message_title,
        )
        if result.get('success'):
            await event.reply("✅ 转存完成")
        else:
            source_note = f"\n来源: {lsp115_source_url}" if lsp115_source_url else ""
            await event.reply(f"❌ 转存失败: {result.get('message') or '未知错误'}{source_note}")
        return True

    if lsp115_detail_urls:
        await event.reply(
            "❌ Lsp115 详情页解析失败，未从“查看资源”页面提取到 115/ed2k/magnet 链接。\n"
            f"详情页: {lsp115_detail_urls[0]}"
        )
        return True

    return False


async def handle_hdhive_message(
    bm_mod: Any,
    event: Any,
    text: str,
    config: dict,
    sender_id: int,
) -> bool:
    hdhive_link = bm_mod._extract_hdhive_link_from_message(event.message)
    if not hdhive_link:
        return False

    message_title = bm_mod._transfer_log_title_from_message_text(text, hdhive_link)
    hdhive_route_token = bm_mod._extract_115_cid_token(text) or bm_mod._forwarded_channel_offline_cid_raw(
        config, event.message
    )
    hdhive_account = bm_mod._route_token_preferred_account(hdhive_route_token, config, 'primary')
    target_cid = bm_mod._extract_115_target_cid(text, config, event.message, hdhive_account)
    hdhive_alt_cid = bm_mod._offline_failover_target_cid(
        config,
        target_cid,
        bm_mod._has_explicit_115_cid(text) or bool(bm_mod._offline_cid_from_forwarded_channel(config, event.message)),
    )
    msg = await event.reply("检测到影巢链接，正在解析资源直链...")

    real_url, note = await bm_mod._resolve_hdhive_115_link(hdhive_link, config)
    note_text = bm_mod._sanitize_hdhive_resolve_note(note)
    if not real_url:
        hint = "" if config.get('hdhive_open_api_key') else "未配置 HDHive Open API 应用 Secret、中转站或 Symedia 桥接。"
        await msg.edit(f"❌ 影巢链接解析失败。{note_text} {hint}".strip())
        return True

    reply_link = bm_mod._extract_115_share_link(real_url) or real_url
    link_type = bm_mod._resource_link_type(reply_link)
    link_label = bm_mod._resource_link_label(link_type)
    client_115, err_msg = _get_115_client_for_account(bm_mod, config, hdhive_account)

    def _parsed_header_lines() -> List[str]:
        hdr = [f"✅ 已解析 {link_label} 链接"]
        hdr.extend(bm_mod._compact_hdhive_resource_feedback(reply_link, link_type))
        if note_text:
            hdr.append(f"解析说明: {note_text}")
        return hdr

    if not client_115:
        lines = _parsed_header_lines() + ["", f"⚠️ 未自动转存：{err_msg}", "如需转存，请配置 115 Cookie 和目标目录 CID。"]
        await msg.edit("\n".join(lines))
        return True

    if not target_cid:
        lines = _parsed_header_lines() + ["", "⚠️ 未自动转存：请在消息中带上 `cid=目标目录`。"]
        await msg.edit("\n".join(lines))
        return True

    if link_type not in ('115', 'ed2k', 'magnet'):
        lines = ["❌ 影巢解析结果不支持自动转存"] + bm_mod._compact_hdhive_resource_feedback(reply_link, link_type)
        if note_text:
            lines.append(f"解析说明: {note_text}")
        await msg.edit("\n".join(lines))
        return True

    lines = _parsed_header_lines() + [""]
    if link_type in ('ed2k', 'magnet'):
        progress_tag = ''
        if hdhive_account == 'secondary':
            progress_tag = '（主号今日配额已尽，直接用副账号）' if bm_mod._offline_quota_exhausted_today('primary') else '（副账号）'
        lines.append(f"正在添加到 115 离线任务{progress_tag}...")
    else:
        lines.append("开始转存到 115 ...")
    await msg.edit("\n".join(lines))

    result = await bm_mod._receive_hdhive_resolved_link(
        client_115,
        config,
        reply_link,
        target_cid=target_cid,
        alt_target_cid=hdhive_alt_cid,
        explicit_cid=bm_mod._extract_explicit_115_cid(text, config),
        cid_token=hdhive_route_token,
        share_folder_clean_override=bm_mod._forwarded_channel_share_folder_clean(config, getattr(event, 'message', None)),
    )
    if link_type == '115' and result.get('need_select'):
        items = result.get('items') or []
        if items:
            bm_mod._store_pending_share(
                bm_mod.PENDING_115_SHARE,
                sender_id,
                {
                    'link': reply_link,
                    'items': items,
                    'target_cid': target_cid,
                    'account': hdhive_account,
                    'source': 'telegram_bot_hdhive',
                    'source_label': 'Telegram Bot 影巢转存',
                    'source_detail': note_text,
                    'fallback_content': hdhive_link,
                    'movie_title': message_title,
                },
            )
            await bm_mod._reply_and_delete_progress(
                event,
                "分享链接包含多个项目，请回复序号或发送 “all/全部”\n\n"
                + bm_mod._format_115_items(items),
                msg,
            )
        else:
            await bm_mod._reply_and_delete_progress(event, "❌ 解析分享内容失败，未获取到文件列表。", msg)
        return True

    bm_mod._log_bot_share_transfer_result(
        result,
        reply_link,
        target_cid=target_cid,
        fallback_content=hdhive_link,
        source="telegram_bot_hdhive",
        source_label=(
            "Telegram Bot 影巢离线转存"
            if link_type in ('ed2k', 'magnet')
            else "Telegram Bot 影巢转存"
        ),
        source_detail=note_text,
        cloud="115_offline" if link_type in ('ed2k', 'magnet') else "115",
        movie_title=message_title,
    )
    feedback = bm_mod._format_hdhive_transfer_result_feedback(result, reply_link, link_type, note_text)
    await bm_mod._reply_and_delete_progress(event, feedback, msg)
    return True


async def _run_compatibility_pass(bm_mod: Any, current_file: str, force: bool = False):
    started_at = time.perf_counter()
    fixed_path = await asyncio.get_running_loop().run_in_executor(
        bm_mod.downloader.executor,
        bm_mod.downloader._maybe_make_telegram_compatible,
        current_file,
        force,
    )
    elapsed = time.perf_counter() - started_at
    if fixed_path and os.path.exists(fixed_path):
        changed = os.path.abspath(fixed_path) != os.path.abspath(current_file)
        return fixed_path, elapsed, changed
    return current_file, elapsed, False


async def _ensure_mp4_for_upload(bm_mod: Any, current_file: str, use_transcode_upload: bool):
    ext = os.path.splitext(current_file)[1].lower()
    if ext == '.mp4':
        return current_file, False, 0.0
    remuxed = ""
    try:
        remuxed = bm_mod.downloader._remux_to_mp4(current_file)
    except Exception as remux_err:
        bm_mod.downloader.log(f"容器修复失败: {remux_err}", "warning")
    if remuxed and os.path.exists(remuxed):
        return remuxed, True, 0.0
    if use_transcode_upload or ext == '.unknown_video':
        try:
            fixed, extra_elapsed, changed = await _run_compatibility_pass(bm_mod, current_file, force=True)
            return fixed, changed, extra_elapsed
        except Exception as force_err:
            bm_mod.downloader.log(f"强制转码为 mp4 失败: {force_err}", "warning")
    return current_file, False, 0.0


async def _handle_download_failure(bm_mod: Any, msg: Any, config: dict, url: str) -> None:
    downloader = bm_mod.downloader
    last_error = (downloader.get_last_error() or "").lower()
    if 'ffmpeg' in last_error:
        await msg.edit(
            "❌ **下载失败（缺少 FFmpeg）**\n"
            "你当前已启用“最高画质”策略，但服务器未安装 FFmpeg，无法合并最佳音视频流。\n"
            "请先安装 FFmpeg 后重试。"
        )
        return

    try:
        platform_key = downloader.get_last_source_platform()
    except Exception:
        platform_key = ""
    platform_key = platform_key or bm_mod._download_platform_from_url(url)
    is_youtube_platform = platform_key == "youtube"
    if hasattr(downloader, "is_cookies_required_error"):
        cookies_required = downloader.is_cookies_required_error()
    else:
        cookies_required = downloader.is_youtube_cookies_required_error()
    restricted_content = (
        hasattr(downloader, "is_platform_content_restricted_error")
        and downloader.is_platform_content_restricted_error()
    )
    ip_or_client_limited = is_youtube_platform and downloader.is_youtube_client_or_ip_limited_error()
    strong_cookies = is_youtube_platform and has_strong_youtube_cookies(bm_mod, config)

    if ip_or_client_limited or (cookies_required and strong_cookies):
        js_runtime_hint = "\n4. 当前服务器缺少 JS 运行时（deno/node），先安装后再试" if downloader.is_js_runtime_missing() else ""
        await msg.edit(
            "❌ **下载失败（YouTube 风控/出口受限）**\n"
            "当前 Cookies 已检测到登录态，但仍被 YouTube 限制。\n"
            "建议依次尝试：\n"
            "1. 临时关闭代理后重试\n"
            "2. 更换网络出口/IP（优先住宅网络）\n"
            "3. 使用该出口网络重新登录并导出 Cookies"
            f"{js_runtime_hint}"
        )
        return

    if restricted_content:
        await msg.edit(bm_mod._format_restricted_content_download_reply(platform_key))
        return

    if cookies_required:
        await msg.edit(bm_mod._format_cookies_required_download_reply(platform_key))
        return

    reason = downloader.get_last_error() or "未拿到可下载的视频流，可能需要代理或有效 Cookies。"
    await msg.edit(f"❌ **下载失败**\n原因: `{reason}`")


async def handle_video_url_download(
    bm_mod: Any,
    client: Any,
    event: Any,
    url: str,
    config: dict,
    sender_id: int,
) -> None:
    downloader = bm_mod.downloader
    if bm_mod._is_guangya_url(url):
        await event.reply(
            "⚠️ 这是光鸭云盘分享链接，不走视频下载。\n"
            "请确认已在 Web 配置页填写光鸭 Access Token 和默认目标目录，"
            "或在消息中带上 `cid=目录ID` / `gy=目录ID` 后重试。"
        )
        return
    if bm_mod._is_telegram_url(url):
        await event.reply("⚠️ Telegram 链接不支持下载，已忽略。")
        return
    if bm_mod._is_hdhive_profile_url(url):
        await event.reply(
            "⚠️ 这是影巢用户主页链接，不是可下载资源链接。\n"
            "请发送影巢资源页（`/resource/...`）或页面中的 115/ed2k/magnet 直链。"
        )
        return
    if "threads.com" in url or "threads.net" in url:
        normalized_threads_url = bm_mod._normalize_threads_url(url)
        if normalized_threads_url != url:
            downloader.log(f"Threads 链接已规范化: {url} -> {normalized_threads_url}", "info")
            url = normalized_threads_url
    if bm_mod._is_recent_url_request(sender_id, url):
        return

    downloader.log(f"Received URL from {sender_id}: {url}")
    msg = await event.reply("收到链接，正在准备下载...")

    default_path, bad_path = bm_mod.resolve_writable_download_dir(config)
    if bad_path:
        downloader.log(f"配置下载目录不可写: {bad_path}，自动回退到项目目录 downloads/", "warning")
    if not default_path:
        await msg.edit("❌ **下载失败**\n原因: `下载目录不可写，请检查 downloader.default_path 权限配置。`")
        return

    try:
        cookies_file = config.get('downloader', {}).get('cookies_file')
        cookies_from_browser = config.get('downloader', {}).get('cookies_from_browser')
        if not cookies_file:
            for p in (os.path.join(bm_mod.CONFIG_DIR, 'cookies.txt'), 'cookies.txt'):
                if os.path.exists(p):
                    cookies_file = os.path.abspath(p)
                    break

        youtube_quality_mode = None
        if "youtube.com" in url or "youtu.be" in url:
            youtube_quality_mode = bm_mod.resolve_youtube_quality_mode(config)
            downloader.log(f"YouTube 下载启用画质覆盖: {youtube_quality_mode}", "info")

        downloader_cfg = ensure_downloader_config(config)
        upload_mode = bm_mod.normalize_upload_mode(
            downloader_cfg.get('upload_mode', 'transcode'),
            default='transcode',
        )
        use_transcode_upload = (upload_mode == 'transcode')
        force_document_mode = (upload_mode == 'document')
        downloader.log(f"上传策略: {upload_mode}", "info")

        download_started_at = time.perf_counter()
        filename = await downloader.download_task(
            url,
            default_path,
            cookies_file,
            cookies_from_browser,
            bm_mod._build_proxy_url_from_config(config, "downloader") or None,
            youtube_quality_mode,
            False,
        )
        download_elapsed = time.perf_counter() - download_started_at

        if not (filename and os.path.exists(filename)):
            await _handle_download_failure(bm_mod, msg, config, url)
            return

        original_download_path = filename
        original_probe = None
        download_meta = downloader.get_last_download_metadata()
        try:
            original_probe = downloader._probe_media_streams(original_download_path)
            original_streaming_compatible = bm_mod.is_streaming_compatible_media(original_probe)
        except Exception:
            original_probe = None
            original_streaming_compatible = False
        if (not original_streaming_compatible) and download_meta.get('assume_streaming_compatible'):
            downloader.log("Threads 视频标记为兼容流媒体，跳过转码判断。", "info")

        compat_elapsed = 0.0
        transcoded_for_upload = False
        force_document_fallback = False
        part_size_kb = 512
        max_upload_bytes = part_size_kb * 1024 * 4000

        assume_streaming_compatible = False
        if use_transcode_upload:
            try:
                filename, compat_elapsed, transcoded_for_upload = await _run_compatibility_pass(bm_mod, filename)
            except Exception as _fix_err:
                downloader.log(f"Upload compatibility precheck failed, fallback to original file: {_fix_err}", "warning")

            probe_now = None
            try:
                probe_now = downloader._probe_media_streams(filename)
            except Exception:
                probe_now = None

            if not bm_mod.is_streaming_compatible_media(probe_now):
                try:
                    filename, extra_elapsed, forced_changed = await _run_compatibility_pass(bm_mod, filename, force=True)
                    compat_elapsed += extra_elapsed
                    if forced_changed:
                        transcoded_for_upload = True
                        assume_streaming_compatible = True
                except Exception as _force_err:
                    downloader.log(f"强制兼容转码失败: {_force_err}", "warning")

                try:
                    probe_now = downloader._probe_media_streams(filename)
                except Exception:
                    probe_now = None

            compatible_after_pass = bm_mod.is_streaming_compatible_media(probe_now)
            if (probe_now is None) and assume_streaming_compatible:
                compatible_after_pass = True

            if not compatible_after_pass:
                force_document_fallback = True
                await msg.edit(
                    "⚠️ **转码失败，改用文件方式上传**\n"
                    "当前源视频不兼容 Telegram 流媒体播放，且兼容转码未成功。\n"
                    "已切换为文件上传（不保证流媒体播放）。"
                )
                downloader.log(
                    f"转码失败，改为文件上传: 源文件不兼容(vcodec={(original_probe or {}).get('vcodec')}, pix_fmt={(original_probe or {}).get('pix_fmt')})。",
                    "warning",
                )

        filename, remuxed_or_transcoded, extra_elapsed = await _ensure_mp4_for_upload(
            bm_mod, filename, use_transcode_upload
        )
        if remuxed_or_transcoded:
            transcoded_for_upload = True
        if extra_elapsed:
            compat_elapsed += extra_elapsed

        try:
            file_size_bytes = os.path.getsize(filename)
        except Exception:
            file_size_bytes = 0

        if file_size_bytes > max_upload_bytes and upload_mode == 'original':
            downloader.log(f"原码文件过大({file_size_bytes} bytes)，超过 Telegram 分片上限，尝试先转码压缩...", "warning")
            try:
                filename, extra_compat_elapsed, changed = await _run_compatibility_pass(bm_mod, filename)
                compat_elapsed += extra_compat_elapsed
                transcoded_for_upload = transcoded_for_upload or changed
                file_size_bytes = os.path.getsize(filename)
            except Exception as _oversize_fix_err:
                downloader.log(f"超限转码尝试失败: {_oversize_fix_err}", "warning")

        if file_size_bytes > max_upload_bytes:
            size_gb = file_size_bytes / (1024 * 1024 * 1024)
            limit_gb = max_upload_bytes / (1024 * 1024 * 1024)
            await msg.edit(
                "❌ **上传失败（文件过大）**\n"
                f"当前文件大小约 `{size_gb:.2f} GB`，超过当前可上传上限约 `{limit_gb:.2f} GB`。\n"
                "建议切换到较低画质（如 1080p）或启用兼容转码后重试。"
            )
            return

        source_url = (download_meta.get('source_url') or url or '').strip()
        source_title = (download_meta.get('title') or '').strip() or os.path.splitext(os.path.basename(filename))[0].strip()
        source_resolution = (download_meta.get('resolution') or '').strip()

        final_probe = None
        try:
            final_probe = downloader._probe_media_streams(filename)
        except Exception:
            final_probe = None

        if not source_resolution and final_probe and final_probe.get('video_stream'):
            try:
                probe_w = int(final_probe.get('width') or 0)
                probe_h = int(final_probe.get('height') or 0)
                if int(final_probe.get('rotation') or 0) % 360 in (90, 270):
                    probe_w, probe_h = probe_h, probe_w
                if probe_w > 0 and probe_h > 0:
                    source_resolution = f"{probe_w}x{probe_h}"
            except Exception:
                pass

        lines = ["✅ **下载完成**", f"文件: `{os.path.basename(filename)}`"]
        if source_url:
            lines.append(f"原链接: {source_url}")
        if source_title:
            lines.append(f"标题: {source_title}")
        if source_resolution:
            lines.append(f"分辨率: {source_resolution}")
        lines.append("正在上传...")
        await msg.edit("\n".join(lines))

        upload_caption_parts = ["下载完成"]
        if source_title:
            upload_caption_parts.append(f"标题: {source_title}")
        if source_resolution:
            upload_caption_parts.append(f"分辨率: {source_resolution}")

        upload_attributes = None
        force_document_upload = force_document_mode
        supports_streaming_upload = not force_document_mode
        try:
            if final_probe and final_probe.get('video_stream'):
                probe_w = int(final_probe.get('width') or 0)
                probe_h = int(final_probe.get('height') or 0)
                if int(final_probe.get('rotation') or 0) % 360 in (90, 270):
                    probe_w, probe_h = probe_h, probe_w
                stream_duration = (final_probe.get('video_stream') or {}).get('duration')
                duration_seconds = int(round(float(stream_duration or 0))) if stream_duration else 0
                if duration_seconds <= 0:
                    duration_seconds = 1
                if probe_w > 0 and probe_h > 0:
                    upload_attributes = [
                        bm_mod.types.DocumentAttributeVideo(
                            duration=duration_seconds,
                            w=probe_w,
                            h=probe_h,
                            supports_streaming=True,
                        )
                    ]
                if force_document_mode:
                    upload_attributes = None
                elif not bm_mod.is_streaming_compatible_media(final_probe):
                    force_document_upload = True
                    supports_streaming_upload = False
                    upload_attributes = None
        except Exception as attr_err:
            downloader.log(f"Upload video attribute probe failed, fallback to auto attributes: {attr_err}", "warning")

        if force_document_fallback:
            force_document_upload = True
            supports_streaming_upload = False
            upload_attributes = None

        if force_document_upload and not force_document_mode:
            downloader.log(
                f"检测到原码可能不兼容 Telegram 流媒体播放(vcodec={(final_probe or {}).get('vcodec')}, pix_fmt={(final_probe or {}).get('pix_fmt')})，改为文件发送避免只有声音无画面。",
                "warning",
            )
        elif force_document_mode:
            downloader.log("当前上传策略为原码文件发送，已强制使用 document 方式上传。", "info")

        upload_started_at = time.perf_counter()
        try:
            await client.send_file(
                event.chat_id,
                filename,
                caption="\n".join(upload_caption_parts),
                attributes=upload_attributes,
                force_document=force_document_upload,
                supports_streaming=supports_streaming_upload,
                part_size_kb=part_size_kb,
            )
        except Exception as upload_err:
            err_text = str(upload_err)
            if 'SaveBigFilePartRequest' in err_text or 'number of file parts is invalid' in err_text.lower():
                size_gb = (os.path.getsize(filename) / (1024 * 1024 * 1024)) if os.path.exists(filename) else 0
                await msg.edit(
                    "❌ **上传失败（文件过大）**\n"
                    f"当前文件大小约 `{size_gb:.2f} GB`，超出当前分片上传限制。\n"
                    "请降低下载画质（建议 1080p）后重试。"
                )
                downloader.log(f"上传失败(分片上限): {upload_err}", "warning")
                return
            raise
        upload_elapsed = time.perf_counter() - upload_started_at

        if (
            transcoded_for_upload
            and os.path.abspath(filename) != os.path.abspath(original_download_path)
            and os.path.exists(filename)
        ):
            try:
                os.remove(filename)
                downloader.log(f"上传成功后已清理转码文件: {os.path.basename(filename)}", "info")
            except Exception as cleanup_err:
                downloader.log(f"转码文件清理失败: {cleanup_err}", "warning")

        downloader.log(
            f"任务耗时统计: download={download_elapsed:.2f}s, compat={compat_elapsed:.2f}s, "
            f"upload={upload_elapsed:.2f}s, upload_mode={upload_mode}, transcoded={transcoded_for_upload}, "
            f"file={os.path.basename(filename)}",
            "info",
        )
        try:
            await msg.delete()
            await event.delete()
        except Exception:
            pass
    except Exception as e:
        downloader.log(f"Bot processing error: {e}", "error")
        await msg.edit(f"发生错误: {str(e)}")


async def dispatch_private_message(
    bm_mod: Any,
    client: Any,
    event: Any,
    waiting_for_cookies: Set[int],
    waiting_for_download_path: Set[int],
) -> None:
    config = bm_mod.load_config()
    if not event.is_private:
        return

    text = (event.text or '').strip()
    if text.startswith('/'):
        return

    if text.startswith((
        "📩 自助观影申请已提交",
        "✅ 资源已入库",
        "⚠️ 已解析到资源链接",
        "❌ 资源未找到",
    )):
        return

    if bm_mod._is_monitor_relay_message(text):
        relay_links = bm_mod._extract_direct_resource_links_from_text(text)
        offline_links = [
            link for link in relay_links if bm_mod._resource_link_type(link) in ('ed2k', 'magnet')
        ]
        if offline_links:
            await bm_mod._add_115_offline_links_reply(event, config, offline_links)
            return
        if not (
            bm_mod._extract_115_share_link_from_message(event.message)
            or bm_mod._extract_guangya_share_link_from_message(event.message)
        ):
            bm_mod.downloader.log("忽略监控转发的 HDHive 结果消息")
            return

    if bm_mod._is_monitor_resource_card_message(event.message, text):
        has_transferable_share = (
            bm_mod._extract_115_share_link_from_message(event.message)
            or bm_mod._extract_guangya_share_link_from_message(event.message)
        )
        if not has_transferable_share:
            bm_mod.downloader.log("忽略监控转发的影视资源卡片")
            return

    sender_id = event.sender_id
    bm_mod.downloader.log(
        f"Bot处理消息 sender={sender_id} msg={getattr(event.message, 'id', 0) or 0}"
    )

    if await handle_cookie_text_or_file(bm_mod, event, text, sender_id, waiting_for_cookies):
        return
    if await handle_download_path_input(bm_mod, event, text, sender_id, waiting_for_download_path):
        return
    if await bm_mod._handle_emoji_to_gif_request(client, event):
        return
    if await bm_mod._handle_telegram_gif_to_gif_file_request(client, event):
        return
    if await bm_mod._handle_guangya_flash_json_import(event, text, config):
        return
    if await handle_guangya_share_flow(bm_mod, event, text, config, sender_id):
        return
    if await handle_115_share_flow(bm_mod, event, text, config, sender_id):
        return

    direct_offline_links = [
        link for link in bm_mod._extract_direct_resource_links_from_text(text)
        if bm_mod._resource_link_type(link) in ('ed2k', 'magnet')
    ]
    if direct_offline_links:
        if await bm_mod._add_115_offline_links_reply(event, config, direct_offline_links):
            return

    if await handle_lsp115_message(bm_mod, event, text, config, sender_id):
        return
    if await handle_hdhive_message(bm_mod, event, text, config, sender_id):
        return

    if event.file and not bm_mod._message_has_any_link(event.message, text):
        await event.reply("请先通过 /start 菜单点击 '🍪 更新 Cookies' 按钮后再发送文件。")
        return

    url_match = re.search(r'https?://\S+', text)
    if url_match:
        url = url_match.group(0).rstrip(')>,.;!\"\'')
        await handle_video_url_download(bm_mod, client, event, url, config, sender_id)
    else:
        await event.reply("请发送有效的视频链接（支持 YouTube/Instagram 等）。")


async def ensure_valid_bot_session(
    bm_mod: Any,
    client: Any,
    session_path: str,
    api_id: int,
    api_hash: str,
    bot_token: str,
    config: dict,
):
    expected_bot_id = bm_mod._extract_bot_id_from_token(bot_token)
    try:
        await client.connect()
        if await client.is_user_authorized():
            me = await client.get_me()
            current_id = int(getattr(me, 'id', 0) or 0)
            is_bot = bool(getattr(me, 'bot', False))

            must_reset = False
            reset_reason = ""
            if not is_bot:
                must_reset = True
                reset_reason = "session is bound to a user account"
            elif expected_bot_id and current_id and current_id != expected_bot_id:
                must_reset = True
                reset_reason = f"session bot id {current_id} != token bot id {expected_bot_id}"

            if must_reset:
                bm_mod.downloader.log(
                    f"Detected stale bot session ({reset_reason}), rebuilding bot session...",
                    "warning",
                )
                await client.disconnect()
                for suffix in ('.session', '.session-journal', '.session-shm', '.session-wal'):
                    try:
                        p = session_path + suffix
                        if os.path.exists(p):
                            os.remove(p)
                    except Exception as e:
                        bm_mod.downloader.log(f"Failed to remove old session file: {e}", "warning")
                telethon_proxy = bm_mod._build_telethon_proxy_from_config(config)
                telethon_args = {"proxy": telethon_proxy} if telethon_proxy else {}
                return bm_mod.TelegramClient(session_path, api_id, api_hash, **telethon_args)
        else:
            await client.disconnect()
    except Exception as e:
        bm_mod.downloader.log(f"Session precheck failed, continue with fresh login attempt: {e}", "warning")
        try:
            await client.disconnect()
        except Exception:
            pass
    return client
