"""Bot Telegram 贴纸 / 自定义表情 / GIF 转换与处理服务（从 app/bot_monitor.py 拆分）。"""

import datetime
import hashlib
import html
import json
import os
import re
import sys
import uuid
from typing import Any, Dict, List, Optional, Set, Tuple


def _bm():
    mod = sys.modules.get("app.bot_monitor") or sys.modules.get("bot_monitor")
    if mod is not None:
        return mod
    try:
        from .. import bot_monitor as _m
        return _m
    except ImportError:
        import bot_monitor as _m
        return _m


def _get_ffmpeg_path() -> str:
    ffmpeg_path = _bm().shutil.which('ffmpeg')
    if ffmpeg_path:
        return ffmpeg_path
    try:
        import imageio_ffmpeg
        return imageio_ffmpeg.get_ffmpeg_exe() or ''
    except Exception:
        return ''


def _is_sticker_or_custom_emoji_document(document) -> bool:
    if not isinstance(document, _bm().types.Document):
        return False
    custom_attr_cls = getattr(_bm().types, 'DocumentAttributeCustomEmoji', None)
    attr_types = (_bm().types.DocumentAttributeSticker,)
    if custom_attr_cls is not None:
        attr_types = attr_types + (custom_attr_cls,)
    attrs = getattr(document, 'attributes', None) or []
    if any(isinstance(attr, attr_types) for attr in attrs):
        return True
    mime_type = (getattr(document, 'mime_type', '') or '').lower()
    return mime_type == 'application/x-tgsticker'


def _document_has_attribute_name(document, attribute_name: str) -> bool:
    wanted = str(attribute_name or "").strip()
    if not wanted:
        return False
    for attr in (getattr(document, 'attributes', None) or []):
        if attr.__class__.__name__ == wanted:
            return True
    return False


def _extract_document_filename(document) -> str:
    for attr in (getattr(document, 'attributes', None) or []):
        file_name = getattr(attr, 'file_name', None)
        if file_name:
            return str(file_name)
    return ""


def _is_telegram_gif_document(document) -> bool:
    if not document:
        return False
    if _bm()._is_sticker_or_custom_emoji_document(document):
        return False

    mime_type = (getattr(document, 'mime_type', '') or '').lower()
    if mime_type == 'image/gif':
        return True

    filename = _bm()._extract_document_filename(document).lower()
    if filename.endswith('.gif'):
        return True

    if _bm()._document_has_attribute_name(document, 'DocumentAttributeAnimated'):
        return mime_type.startswith('video/') or mime_type in ('', 'application/octet-stream')
    return False


def _guess_telegram_gif_source_extension(media) -> str:
    document = media if isinstance(media, _bm().types.Document) else getattr(media, 'document', None)
    filename = _bm()._extract_document_filename(document)
    if filename:
        ext = os.path.splitext(filename)[1].lower()
        if ext in ('.gif', '.mp4', '.webm', '.mov', '.mkv'):
            return ext

    mime_type = (getattr(document, 'mime_type', '') or '').lower()
    if mime_type == 'image/gif':
        return '.gif'
    if mime_type == 'video/webm':
        return '.webm'
    if mime_type == 'video/quicktime':
        return '.mov'
    if mime_type.startswith('video/'):
        return '.mp4'
    return '.mp4'


def _extract_custom_emoji_document_ids(msg) -> List[int]:
    custom_emoji_ent_cls = getattr(_bm().types, 'MessageEntityCustomEmoji', None)
    if custom_emoji_ent_cls is None:
        return []
    ids: List[int] = []
    for ent in (getattr(msg, 'entities', None) or []):
        if isinstance(ent, custom_emoji_ent_cls):
            document_id = getattr(ent, 'document_id', None)
            if document_id:
                try:
                    ids.append(int(document_id))
                except Exception:
                    pass
    return ids


def _guess_emoji_source_extension(media) -> str:
    document = None
    if isinstance(media, _bm().types.Document):
        document = media
    else:
        document = getattr(media, 'document', None)

    mime_type = (getattr(document, 'mime_type', '') or '').lower()
    if mime_type == 'application/x-tgsticker':
        return '.tgs'
    if mime_type == 'video/webm':
        return '.webm'
    if mime_type == 'image/webp':
        return '.webp'
    if mime_type == 'image/png':
        return '.png'
    if mime_type == 'image/jpeg':
        return '.jpg'
    return '.sticker'


def _convert_static_image_to_gif(input_path: str, output_path: str) -> None:
    _bm()._convert_media_with_ffmpeg(input_path, output_path)


def _convert_media_with_ffmpeg(input_path: str, output_path: str) -> None:
    ffmpeg_path = _bm()._get_ffmpeg_path()
    if not ffmpeg_path:
        raise RuntimeError("缺少 FFmpeg，无法转换视频/动态表情。")

    palette_path = output_path + '.palette.png'
    vf = 'fps=15,scale=512:-1:flags=lanczos'
    try:
        _bm().subprocess.run(
            [ffmpeg_path, '-y', '-i', input_path, '-vf', f'{vf},palettegen=reserve_transparent=1', palette_path],
            check=True,
            capture_output=True,
            text=True,
            timeout=60,
        )
        _bm().subprocess.run(
            [
                ffmpeg_path, '-y',
                '-i', input_path,
                '-i', palette_path,
                '-lavfi', f'{vf} [x]; [x][1:v] paletteuse=alpha_threshold=128',
                '-loop', '0',
                output_path,
            ],
            check=True,
            capture_output=True,
            text=True,
            timeout=60,
        )
    except _bm().subprocess.CalledProcessError as e:
        err_text = (e.stderr or e.stdout or '').strip()
        tail = '\n'.join(err_text.splitlines()[-8:]) if err_text else str(e)
        raise RuntimeError(f"FFmpeg 转换失败: {tail}") from e
    finally:
        try:
            if os.path.exists(palette_path):
                os.remove(palette_path)
        except Exception:
            pass


def _convert_tgs_to_gif(input_path: str, output_path: str) -> None:
    ffmpeg_error = ""
    try:
        _bm()._convert_media_with_ffmpeg(input_path, output_path)
        if os.path.exists(output_path) and os.path.getsize(output_path) > 0:
            return
    except Exception as e:
        ffmpeg_error = str(e)

    converter = _bm().shutil.which('lottie_convert.py') or _bm().shutil.which('lottie_convert')
    if not converter:
        hint = "缺少 lottie 转换工具"
        if ffmpeg_error:
            hint = f"FFmpeg 也无法处理 .tgs（{ffmpeg_error}）"
        raise RuntimeError(f"{hint}，无法转换 .tgs 动态表情。")

    candidates = [
        [converter, input_path, output_path],
        [converter, '--gif', input_path, output_path],
    ]
    last_error = ''
    for cmd in candidates:
        try:
            _bm().subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=60)
            if os.path.exists(output_path) and os.path.getsize(output_path) > 0:
                return
        except _bm().subprocess.CalledProcessError as e:
            last_error = (e.stderr or e.stdout or str(e)).strip()
        except Exception as e:
            last_error = str(e)
    tail = '\n'.join((last_error or '未知错误').splitlines()[-8:])
    if ffmpeg_error:
        raise RuntimeError(f"TGS 转换失败。FFmpeg: {ffmpeg_error}；Lottie: {tail}")
    raise RuntimeError(f"Lottie 转换失败: {tail}")


def _convert_telegram_emoji_to_gif(input_path: str, output_path: str) -> None:
    ext = os.path.splitext(input_path)[1].lower()
    if ext == '.tgs':
        _bm()._convert_tgs_to_gif(input_path, output_path)
    elif ext in ('.webm', '.mp4', '.mov', '.mkv'):
        _bm()._convert_media_with_ffmpeg(input_path, output_path)
    elif ext in ('.webp', '.png', '.jpg', '.jpeg'):
        _bm()._convert_static_image_to_gif(input_path, output_path)
    else:
        _bm()._convert_media_with_ffmpeg(input_path, output_path)


async def _collect_telegram_emoji_sources(client, msg) -> List[Tuple[str, object, str]]:
    sources: List[Tuple[str, object, str]] = []
    media = getattr(msg, 'media', None)
    document = getattr(media, 'document', None)
    if _bm()._is_sticker_or_custom_emoji_document(document):
        alt = ''
        for attr in (getattr(document, 'attributes', None) or []):
            alt = getattr(attr, 'alt', '') or alt
        sources.append((alt or 'sticker', media, _bm()._guess_emoji_source_extension(media)))

    custom_emoji_ids = _bm()._extract_custom_emoji_document_ids(msg)
    if custom_emoji_ids:
        try:
            docs = await client(_bm().functions.messages.GetCustomEmojiDocumentsRequest(document_id=custom_emoji_ids))
            for idx, doc in enumerate(docs or [], start=1):
                if _bm()._is_sticker_or_custom_emoji_document(doc):
                    sources.append((f'custom_emoji_{idx}', doc, _bm()._guess_emoji_source_extension(doc)))
        except Exception as e:
            _bm().downloader.log(f"获取自定义 emoji 文档失败: {e}", "warning")
    return sources


async def _handle_telegram_gif_to_gif_file_request(client, event) -> bool:
    msg = event.message
    media = getattr(msg, 'media', None)
    document = getattr(media, 'document', None)
    if not _bm()._is_telegram_gif_document(document) and not bool(getattr(msg, 'gif', False)):
        return False

    os.makedirs(_bm().BOT_EMOJI_GIF_DIR, exist_ok=True)
    status_msg = await event.reply("检测到 Telegram GIF 动图，正在生成可下载的 GIF 文件...")
    ts = int(_bm().time.time() * 1000)
    ext = _bm()._guess_telegram_gif_source_extension(media)
    raw_path = os.path.join(_bm().BOT_EMOJI_GIF_DIR, f'telegram_gif_{event.sender_id}_{ts}{ext}')
    gif_path = os.path.join(_bm().BOT_EMOJI_GIF_DIR, f'telegram_gif_{event.sender_id}_{ts}.gif')

    try:
        downloaded = await client.download_media(media or msg, file=raw_path)
        if downloaded and downloaded != raw_path:
            raw_path = downloaded
        if not raw_path or not os.path.exists(raw_path):
            raise RuntimeError("下载 GIF 源文件失败")

        if os.path.splitext(raw_path)[1].lower() == '.gif':
            if os.path.abspath(raw_path) != os.path.abspath(gif_path):
                _bm().shutil.copyfile(raw_path, gif_path)
        else:
            loop = _bm().asyncio.get_running_loop()
            await loop.run_in_executor(
                _bm().downloader.executor,
                _bm()._convert_telegram_emoji_to_gif,
                raw_path,
                gif_path,
            )
        if not os.path.exists(gif_path) or os.path.getsize(gif_path) <= 0:
            raise RuntimeError("GIF 文件为空或未生成")

        await client.send_file(
            event.chat_id,
            gif_path,
            caption="telegram_gif.gif",
            force_document=True,
        )
        await status_msg.edit("✅ 已生成 GIF 动图文件，可直接下载。")
    except Exception as e:
        _bm().downloader.log(f"Telegram GIF 转文件失败 sender={event.sender_id}, err={e}", "warning")
        await status_msg.edit(f"❌ GIF 动图转文件失败。\n原因: `{e}`")
    finally:
        for p in (raw_path, gif_path):
            try:
                if p and os.path.exists(p):
                    os.remove(p)
            except Exception:
                pass
    return True


async def _handle_emoji_to_gif_request(client, event) -> bool:
    sources = await _bm()._collect_telegram_emoji_sources(client, event.message)
    if not sources:
        return False

    dedup_sources: List[Tuple[str, object, str]] = []
    seen_doc_ids: Set[int] = set()
    for label, media, ext in sources:
        doc = media if isinstance(media, _bm().types.Document) else getattr(media, 'document', None)
        doc_id = int(getattr(doc, 'id', 0) or 0) if doc else 0
        if doc_id and doc_id in seen_doc_ids:
            continue
        if doc_id:
            seen_doc_ids.add(doc_id)
        dedup_sources.append((label, media, ext))

    if not dedup_sources:
        return False

    os.makedirs(_bm().BOT_EMOJI_GIF_DIR, exist_ok=True)
    status_msg = await event.reply("检测到 TG 表情，正在生成 GIF...")
    success_count = 0
    failed: List[str] = []
    total = len(dedup_sources)

    for idx, (label, media, ext) in enumerate(dedup_sources, start=1):
        ts = int(_bm().time.time() * 1000)
        raw_path = os.path.join(_bm().BOT_EMOJI_GIF_DIR, f'emoji_{event.sender_id}_{ts}_{idx}{ext}')
        gif_path = os.path.join(_bm().BOT_EMOJI_GIF_DIR, f'emoji_{event.sender_id}_{ts}_{idx}.gif')
        try:
            downloaded = await client.download_media(media, file=raw_path)
            if downloaded and downloaded != raw_path:
                raw_path = downloaded
            if not raw_path or not os.path.exists(raw_path):
                raise RuntimeError("下载表情文件失败")

            loop = _bm().asyncio.get_running_loop()
            await loop.run_in_executor(
                _bm().downloader.executor,
                _bm()._convert_telegram_emoji_to_gif,
                raw_path,
                gif_path,
            )
            if not os.path.exists(gif_path) or os.path.getsize(gif_path) <= 0:
                raise RuntimeError("GIF 文件为空或未生成")

            caption = f"emoji_{idx}_of_{total}.gif"
            if label and label not in ('sticker', f'custom_emoji_{idx}'):
                caption += f" | {label}"
            await client.send_file(
                event.chat_id,
                gif_path,
                caption=caption,
                force_document=True,
            )
            success_count += 1
        except Exception as e:
            failed.append(f"{idx}:{label or 'emoji'}:{e}")
            _bm().downloader.log(f"表情转 GIF 失败 idx={idx}, label={label}, err={e}", "warning")
        finally:
            for p in (raw_path, gif_path):
                try:
                    if p and os.path.exists(p):
                        os.remove(p)
                except Exception:
                    pass

    if success_count and not failed:
        await status_msg.edit(f"✅ 已生成 {success_count} 个 GIF，可直接下载。")
    elif success_count and failed:
        first = failed[0]
        await status_msg.edit(
            f"⚠️ 已生成 {success_count} 个 GIF，另有 {len(failed)} 个失败。\n首个失败: `{first}`"
        )
    else:
        first = failed[0] if failed else "未知错误"
        await status_msg.edit(f"❌ 表情转 GIF 失败。\n原因: `{first}`")
    return True
