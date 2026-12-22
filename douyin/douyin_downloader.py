#!/usr/bin/env python3
"""Async media downloader for data captured by douyin_collector.py.

Each post gets its own folder named after its aweme ID. Images and videos
are downloaded concurrently, while info.json stores the post metadata,
source links, selected quality, and local file details.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import re
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlsplit

import requests

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_CAPTURE_DIR = BASE_DIR / "captures"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/159.0.0.0 Safari/537.36 Edg/159.0.0.0"
)
IMAGE_EXTENSIONS = {
    ".jpg",
    ".jpeg",
    ".png",
    ".webp",
    ".gif",
    ".bmp",
    ".avif",
    ".heic",
}
VIDEO_EXTENSIONS = {".mp4", ".mov", ".webm", ".m4v", ".mkv", ".flv"}
CONTENT_TYPE_EXTENSIONS = {
    "image/jpeg": ".jpg",
    "image/jpg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
    "image/gif": ".gif",
    "image/avif": ".avif",
    "image/heic": ".heic",
    "video/mp4": ".mp4",
    "video/quicktime": ".mov",
    "video/webm": ".webm",
    "video/x-m4v": ".m4v",
}
CHUNK_SIZE = 1024 * 1024
_THREAD_LOCAL = threading.local()


@dataclass(frozen=True, slots=True)
class MediaTask:
    index: int
    stem: str
    kind: str
    candidates: list[str]


def normalize_user_id(raw: str) -> str | None:
    value = unquote(str(raw or "")).strip().strip("\"'")
    match = re.search(r"/user/([A-Za-z0-9_-]+)", value)
    if match:
        value = match.group(1)
    value = value.strip().rstrip("/")
    if value and re.fullmatch(r"[A-Za-z0-9_-]+", value):
        return value
    return None


def ask_user_id() -> str:
    while True:
        try:
            raw = input("Douyin user ID (sec_user_id or profile URL): ")
        except (EOFError, KeyboardInterrupt):
            print("", flush=True)
            raise SystemExit("No user ID supplied; exiting.")
        user_id = normalize_user_id(raw)
        if user_id:
            return user_id
        print("Invalid user ID. Please try again.", flush=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Download all captured media concurrently into per-post folders."
        )
    )
    parser.add_argument(
        "--user-id",
        default="",
        help="sec_user_id or profile URL; prompt when omitted",
    )
    parser.add_argument(
        "--capture-dir",
        default=str(DEFAULT_CAPTURE_DIR),
        help="Directory containing <user_id>/douyin_videos.json",
    )
    parser.add_argument(
        "--overwrite",
        action="store_true",
        help="Replace existing files with fresh downloads",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=3,
        help="Attempts per media URL",
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=60.0,
        help="Connect/read timeout per request in seconds",
    )
    parser.add_argument(
        "--concurrency",
        type=int,
        default=6,
        help="Maximum concurrent media downloads",
    )
    parser.add_argument(
        "--min-delay",
        type=float,
        default=0.05,
        help="Minimum random delay per network request, seconds",
    )
    parser.add_argument(
        "--max-delay",
        type=float,
        default=0.25,
        help="Maximum random delay per network request, seconds",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=0,
        help="Debug limit on number of posts; 0 means all",
    )
    return parser.parse_args()


def validate_args(args: argparse.Namespace) -> None:
    if args.retries <= 0:
        raise SystemExit("--retries must be positive")
    if args.timeout <= 0:
        raise SystemExit("--timeout must be positive")
    if args.concurrency <= 0:
        raise SystemExit("--concurrency must be positive")
    if args.min_delay < 0 or args.max_delay < 0:
        raise SystemExit("Delays cannot be negative")
    if args.min_delay > args.max_delay:
        raise SystemExit("--min-delay cannot exceed --max-delay")
    if args.limit < 0:
        raise SystemExit("--limit cannot be negative")


def pick_extension(url: str, content_type: str, kind: str) -> str:
    allowed = IMAGE_EXTENSIONS if kind == "image" else VIDEO_EXTENSIONS
    suffix = Path(unquote(urlsplit(url).path)).suffix.lower()
    if suffix in allowed:
        return suffix
    mapped = CONTENT_TYPE_EXTENSIONS.get(content_type.lower())
    if mapped in allowed:
        return mapped
    return ".jpg" if kind == "image" else ".mp4"


def find_existing(folder: Path, stem: str) -> Path | None:
    for path in sorted(folder.glob(stem + ".*")):
        if (
            path.is_file()
            and not path.name.endswith(".part")
            and path.stat().st_size > 0
        ):
            return path
    return None


def _remove_file(path: Path) -> None:
    try:
        path.unlink()
    except OSError:
        pass


def _get_thread_session() -> requests.Session:
    """Return one keep-alive requests session per worker thread."""
    session = getattr(_THREAD_LOCAL, "session", None)
    if session is None:
        session = requests.Session()
        session.headers.update(
            {
                "User-Agent": USER_AGENT,
                "Referer": "https://www.douyin.com/",
                "Accept": "*/*",
            }
        )
        _THREAD_LOCAL.session = session
    return session


def download_media_blocking(
    candidates: list[str],
    folder: Path,
    stem: str,
    kind: str,
    rng: random.Random,
    *,
    overwrite: bool,
    retries: int,
    timeout: float,
    min_delay: float,
    max_delay: float,
) -> dict[str, Any]:
    """Download one logical media item synchronously in a worker thread."""
    candidates = list(
        dict.fromkeys(
            url for url in candidates if isinstance(url, str) and url.strip()
        )
    )
    existing = find_existing(folder, stem)
    preferred_ext = (
        pick_extension(candidates[0], "", kind) if candidates else ""
    )
    if existing and not overwrite:
        if not preferred_ext or existing.suffix.lower() == preferred_ext:
            return {
                "kind": kind,
                "stem": stem,
                "status": "exists",
                "file": existing.name,
                "bytes": existing.stat().st_size,
                "url": candidates[0] if candidates else "",
            }
    if overwrite:
        for old in list(folder.glob(stem + ".*")):
            if old.is_file():
                _remove_file(old)
    if not candidates:
        return {
            "kind": kind,
            "stem": stem,
            "status": "failed",
            "file": "",
            "bytes": 0,
            "url": "",
            "error": "no media URL",
        }

    errors: list[str] = []
    for url in candidates:
        for attempt in range(1, retries + 1):
            temp_path: Path | None = None
            try:
                delay = rng.uniform(min_delay, max_delay)
                if delay > 0:
                    time.sleep(delay)
                with _get_thread_session().get(
                    url,
                    stream=True,
                    timeout=timeout,
                ) as response:
                    if response.status_code != 200:
                        raise RuntimeError(f"HTTP {response.status_code}")
                    header = response.headers.get("Content-Type", "")
                    content_type = header.split(";", 1)[0].strip().lower()
                    if (
                        content_type.startswith("text/")
                        or content_type == "application/json"
                    ):
                        raise ValueError(
                            f"unexpected Content-Type: {content_type}"
                        )
                    extension = pick_extension(
                        response.url or url,
                        content_type,
                        kind,
                    )
                    destination = folder / f"{stem}{extension}"
                    temp_path = folder / f"{stem}{extension}.part"
                    received = 0
                    with temp_path.open("wb") as output:
                        for chunk in response.iter_content(CHUNK_SIZE):
                            if chunk:
                                output.write(chunk)
                                received += len(chunk)
                    if received <= 0:
                        raise ValueError("empty response body")
                    os.replace(temp_path, destination)
                    temp_path = None
                    for old in list(folder.glob(stem + ".*")):
                        if (
                            old.is_file()
                            and old.name != destination.name
                            and not old.name.endswith(".part")
                        ):
                            _remove_file(old)
                    return {
                        "kind": kind,
                        "stem": stem,
                        "status": "downloaded",
                        "file": destination.name,
                        "bytes": received,
                        "url": url,
                        "content_type": content_type,
                    }
            except Exception as exc:
                errors.append(f"{type(exc).__name__}: {str(exc)[:160]}")
                if temp_path is not None:
                    _remove_file(temp_path)
                if attempt < retries:
                    backoff = min(2.0 ** (attempt - 1), 5.0)
                    time.sleep(backoff + rng.uniform(0.0, 0.5))
    return {
        "kind": kind,
        "stem": stem,
        "status": "failed",
        "file": "",
        "bytes": 0,
        "url": candidates[0],
        "error": "; ".join(errors[-3:]),
    }


async def download_media(
    semaphore: asyncio.Semaphore,
    candidates: list[str],
    folder: Path,
    stem: str,
    kind: str,
    rng: random.Random,
    *,
    overwrite: bool,
    retries: int,
    timeout: float,
    min_delay: float,
    max_delay: float,
) -> dict[str, Any]:
    """Run the blocking request code in a worker thread with concurrency."""
    async with semaphore:
        return await asyncio.to_thread(
            download_media_blocking,
            candidates,
            folder,
            stem,
            kind,
            rng,
            overwrite=overwrite,
            retries=retries,
            timeout=timeout,
            min_delay=min_delay,
            max_delay=max_delay,
        )


def build_tasks(item: dict[str, Any]) -> list[tuple[str, str, list[str]]]:
    """Return (file_stem, kind, candidate_urls) for one captured post."""
    tasks: list[tuple[str, str, list[str]]] = []
    post_type = item.get("post_type")
    if post_type in ("image", "live_photo"):
        image_urls = item.get("image_urls") or []
        download_urls = item.get("image_download_urls") or []
        candidate_lists = item.get("image_url_candidates") or []
        width = max(2, len(str(len(image_urls))))
        for index, primary in enumerate(image_urls):
            candidates: list[str] = []
            if index < len(candidate_lists) and isinstance(
                candidate_lists[index], list
            ):
                candidates.extend(candidate_lists[index])
            candidates.append(primary)
            if index < len(download_urls) and download_urls[index]:
                candidates.append(download_urls[index])
            deduped = list(dict.fromkeys(candidates))
            tasks.append((f"image_{index + 1:0{width}d}", "image", deduped))
        if post_type == "live_photo":
            tasks.append(
                ("live", "live_video", list(item.get("live_video_urls") or []))
            )
    elif post_type == "video":
        tasks.append(("video", "video", list(item.get("video_urls") or [])))
    return tasks


def _now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


async def process_post(
    post_no: int,
    total_posts: int,
    item: dict[str, Any],
    tasks: list[MediaTask],
    user_dir: Path,
    semaphore: asyncio.Semaphore,
    rng: random.Random,
    args: argparse.Namespace,
) -> dict[str, Any]:
    video_id = str(item.get("video_id") or "").strip()
    if not re.fullmatch(r"[A-Za-z0-9_-]+", video_id):
        print(
            f"[{post_no}/{total_posts}] invalid post ID: {video_id!r}",
            flush=True,
        )
        return {
            "complete": False,
            "downloaded": 0,
            "existing": 0,
            "failed": max(1, len(tasks)),
        }

    post_dir = user_dir / video_id
    post_dir.mkdir(parents=True, exist_ok=True)
    title = str(item.get("title") or "")
    title = title.replace("\r", " ").replace("\n", " ")[:55]
    post_type = item.get("post_type")
    print(
        f"[{post_no}/{total_posts}] {video_id} [{post_type}] {title}",
        flush=True,
    )

    async def run_task(task: MediaTask) -> dict[str, Any]:
        result = await download_media(
            semaphore,
            task.candidates,
            post_dir,
            task.stem,
            task.kind,
            rng,
            overwrite=args.overwrite,
            retries=args.retries,
            timeout=args.timeout,
            min_delay=args.min_delay,
            max_delay=args.max_delay,
        )
        result["index"] = task.index
        status = result["status"]
        if status == "downloaded":
            size_kb = result["bytes"] / 1024
            print(
                f"[{video_id}] {result['file']} downloaded ({size_kb:.1f} KB)",
                flush=True,
            )
        elif status == "failed":
            print(
                f"[{video_id}] {task.kind} failed: {result.get('error', '')}",
                flush=True,
            )
        return result

    results = await asyncio.gather(*(run_task(task) for task in tasks))
    downloaded = sum(r["status"] == "downloaded" for r in results)
    existing = sum(r["status"] == "exists" for r in results)
    failed = sum(r["status"] == "failed" for r in results)
    complete = bool(tasks) and failed == 0

    info = dict(item)
    info["info_generated_at"] = _now_iso()
    info["download_complete"] = complete
    info["downloaded_media"] = results
    info_path = post_dir / "info.json"
    info_path.write_text(
        json.dumps(info, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    print(
        f"[{post_no}/{total_posts}] {video_id} complete={complete} "
        f"new={downloaded} existing={existing} failed={failed}",
        flush=True,
    )
    if not tasks:
        print(f"[{video_id}] no downloadable media links.", flush=True)
    return {
        "complete": complete,
        "downloaded": downloaded,
        "existing": existing,
        "failed": failed,
    }


async def run(args: argparse.Namespace) -> int:
    validate_args(args)
    capture_root = Path(args.capture_dir).expanduser().resolve()
    raw_user_id = args.user_id.strip()
    user_id = normalize_user_id(raw_user_id) if raw_user_id else None
    if not user_id:
        if raw_user_id:
            raise SystemExit("Invalid user ID or profile URL.")
        user_id = ask_user_id()

    user_dir = capture_root / user_id
    data_path = user_dir / "douyin_videos.json"
    if not data_path.is_file():
        print(f"Capture data not found: {data_path}", flush=True)
        print(
            "Run douyin_collector.py for this user before downloading.",
            flush=True,
        )
        return 1
    try:
        capture = json.loads(data_path.read_text(encoding="utf-8"))
        all_posts = capture.get("videos") or []
    except (OSError, json.JSONDecodeError) as exc:
        print(
            f"Failed to read capture data: {type(exc).__name__}: {exc}",
            flush=True,
        )
        return 1
    if not all_posts:
        print("Capture data contains no posts.", flush=True)
        return 1

    posts = all_posts[: args.limit] if args.limit > 0 else all_posts
    rng = random.SystemRandom()
    started_at = _now_iso()

    task_groups: list[list[MediaTask]] = []
    task_index = 1
    for item in posts:
        group: list[MediaTask] = []
        for stem, kind, candidates in build_tasks(item):
            group.append(MediaTask(task_index, stem, kind, candidates))
            task_index += 1
        task_groups.append(group)
    total_tasks = task_index - 1

    semaphore = asyncio.Semaphore(args.concurrency)

    print(f"User ID: {user_id}", flush=True)
    print(f"User folder: {user_dir}", flush=True)
    print(
        f"Posts: {len(posts)}; media tasks: {total_tasks}; "
        f"concurrency: {args.concurrency}",
        flush=True,
    )

    coroutines = [
        process_post(
            post_no,
            len(posts),
            item,
            task_groups[post_no - 1],
            user_dir,
            semaphore,
            rng,
            args,
        )
        for post_no, item in enumerate(posts, 1)
    ]
    outcomes = await asyncio.gather(
        *coroutines,
        return_exceptions=True,
    )

    downloaded = 0
    skipped = 0
    failed = 0
    completed_posts = 0
    for index, outcome in enumerate(outcomes):
        if isinstance(outcome, Exception):
            video_id = posts[index].get("video_id")
            print(
                f"[{video_id}] post failed: "
                f"{type(outcome).__name__}: {outcome}",
                flush=True,
            )
            failed += 1
            continue
        downloaded += outcome["downloaded"]
        skipped += outcome["existing"]
        failed += outcome["failed"]
        if outcome["complete"]:
            completed_posts += 1

    summary = {
        "user_id": user_id,
        "source_data": str(data_path),
        "started_at": started_at,
        "finished_at": _now_iso(),
        "concurrency": args.concurrency,
        "posts_total": len(posts),
        "posts_complete": completed_posts,
        "media_total": total_tasks,
        "media_downloaded": downloaded,
        "media_skipped_existing": skipped,
        "media_failed": failed,
    }
    summary_path = user_dir / "download_summary.json"
    summary_path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )

    print("", flush=True)
    print(
        f"Completed: {completed_posts}/{len(posts)} posts; "
        f"new={downloaded} existing={skipped} failed={failed}",
        flush=True,
    )
    print(f"User folder: {user_dir}", flush=True)
    print(f"Download summary: {summary_path}", flush=True)
    if failed > 0 or completed_posts < len(posts):
        print(
            "Some media downloads are incomplete. Re-run the script to "
            "resume; existing files are skipped.",
            flush=True,
        )
        return 2
    return 0


def main() -> int:
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        pass
    args = parse_args()
    return asyncio.run(run(args))


if __name__ == "__main__":
    raise SystemExit(main())
