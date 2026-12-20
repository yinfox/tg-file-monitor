#!/usr/bin/env python3
"""Prune leftover Emby mixed-library folders that contain no playable video.

The poster scheduler reports ``该文件夹内没有可用于截帧的视频`` for Emby
``Folder`` items whose directory holds no video/strm at all — usually only a
cover image or a lone ``.nfo`` left behind after the media file was moved or
removed.  The app now skips these folders silently and (when
``poster_scheduler_remove_dead_items`` is on) deletes the empty directory.

This script cleans up folders that were already marked as skipped before that
change, without waiting for the next review cycle.

Safety rules (same as ``_emby_prune_empty_poster_folder`` in the service):

* only direct children of the supplied ``--root`` directories are inspected;
* a directory is removed only when it has no video/strm file anywhere below it,
  no symlinks, and every file is a known residual sidecar
  (image / nfo / subtitle);
* dry run unless ``--apply`` is given;
* ``--max-delete`` caps removals per run.

Examples::

    # list what would be removed
    python3 scripts/prune_empty_emby_folders.py --root /media/av/tg

    # remove them
    python3 scripts/prune_empty_emby_folders.py --root /media/av/tg --apply
"""
import argparse
import os
import sys

VIDEO_EXTS = {
    ".strm", ".mp4", ".mkv", ".avi", ".mov", ".wmv", ".ts", ".m2ts", ".m4v",
    ".rmvb", ".rm", ".flv", ".webm", ".mpg", ".mpeg", ".vob", ".iso", ".3gp",
    ".f4v", ".mts", ".divx", ".asf", ".dat",
}
RESIDUAL_EXTS = {
    ".jpg", ".jpeg", ".png", ".webp", ".gif", ".bmp", ".tbn",
    ".nfo", ".bif", ".srt", ".ass", ".ssa", ".vtt", ".sub",
}


def inspect_folder(directory):
    """Return (files, subdirs, reason). reason is '' when the folder is a shell."""
    try:
        if os.path.islink(directory) or os.path.ismount(directory):
            return [], [], "符号链接或挂载点"
    except OSError as exc:
        return [], [], f"检查失败：{exc}"
    parts = [p for p in os.path.abspath(directory).split(os.sep) if p]
    if len(parts) < 3:
        return [], [], "层级过浅"
    files, subdirs = [], []
    try:
        for root, dirnames, filenames in os.walk(directory, followlinks=False):
            for name in dirnames:
                full = os.path.join(root, name)
                if os.path.islink(full):
                    return [], [], "含符号链接"
                subdirs.append(full)
            for name in filenames:
                full = os.path.join(root, name)
                if os.path.islink(full):
                    return [], [], "含符号链接"
                ext = os.path.splitext(name)[1].lower()
                if ext in VIDEO_EXTS:
                    return [], [], "仍有视频文件"
                if ext not in RESIDUAL_EXTS:
                    return [], [], f"未知文件 {name[:40]}"
                files.append(full)
    except OSError as exc:
        return [], [], f"读取失败：{exc}"
    return files, subdirs, ""


def remove_shell(directory, files, subdirs):
    for path in files:
        os.remove(path)
    for path in sorted(subdirs, key=len, reverse=True):
        os.rmdir(path)
    os.rmdir(directory)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--root", action="append", default=[], help="媒体根目录，可重复，仅检查其直接子目录")
    parser.add_argument("--apply", action="store_true", help="真正删除（默认只列出）")
    parser.add_argument("--max-delete", type=int, default=200, help="单次最多删除目录数")
    args = parser.parse_args(argv)
    if not args.root:
        parser.error("至少指定一个 --root，例如 --root /media/av/tg")
    total = shells = deleted = 0
    skipped = {}
    for root in args.root:
        if not os.path.isdir(root):
            print(f"[skip] 根目录不存在：{root}", file=sys.stderr)
            continue
        for name in sorted(os.listdir(root)):
            directory = os.path.join(root, name)
            if not os.path.isdir(directory):
                continue
            total += 1
            files, subdirs, reason = inspect_folder(directory)
            if reason:
                skipped[reason.split(" ")[0]] = skipped.get(reason.split(" ")[0], 0) + 1
                continue
            shells += 1
            if args.apply:
                if deleted >= args.max_delete:
                    skipped["超过max-delete"] = skipped.get("超过max-delete", 0) + 1
                    continue
                try:
                    remove_shell(directory, files, subdirs)
                    deleted += 1
                    print(f"[deleted] {directory}")
                except OSError as exc:
                    print(f"[error] {directory}: {exc}", file=sys.stderr)
            else:
                print(f"[would delete] {directory} （残留 {len(files)} 个文件）")
    print(f"检查目录 {total} 个，空壳 {shells} 个，{'已删除' if args.apply else '待删除(加 --apply 才删)'} "
          f"{deleted if args.apply else shells} 个；跳过原因：{skipped or '无'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
