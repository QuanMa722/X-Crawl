#!/usr/bin/env python3
"""Async Douyin collector using a real, persistent Edge browser session.

The page's own JavaScript generates a_bogus and other signed parameters.
This client listens for /aweme/v1/web/aweme/post/ responses, parses every
page, ranks the available media variants by quality, and saves JSON + CSV.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import random
import re
import sys
from collections import deque
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlsplit

from playwright.async_api import Error as PlaywrightError
from playwright.async_api import Response, async_playwright

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_PROFILE = BASE_DIR / "edge-profile"
DEFAULT_OUTPUT_DIR = BASE_DIR / "captures"
API_PATH = "/aweme/v1/web/aweme/post/"
CSV_FIELDS = [
    "video_id",
    "title",
    "author_name",
    "post_type",
    "aweme_type",
    "image_count",
    "video_urls",
    "live_video_urls",
    "cover_urls",
    "image_urls",
    "image_download_urls",
    "music_urls",
    "like_count",
    "publish_time",
]
AUDIO_EXTENSIONS = (".mp3", ".m4a", ".aac", ".wav", ".ogg", ".flac")
FALLBACK_TITLE = "Untitled"
POLL_INTERVAL = 0.1
SCROLL_COOLDOWN = 0.6
INITIAL_SCROLL_DELAY = 4.0

# Kept as escapes so the source file itself remains ASCII-only.
_LOGIN_MARKERS = (
    "\u767b\u5f55\u540e\u514d\u8d39\u7545\u4eab",
    "\u626b\u7801\u767b\u5f55",
)
_LOGIN_MARKER_JS_0 = json.dumps(_LOGIN_MARKERS[0])
_LOGIN_MARKER_JS_1 = json.dumps(_LOGIN_MARKERS[1])
LOGIN_WALL_JS = (
    "() => {\n"
    "  const text = document.body ? document.body.innerText : '';\n"
    f"  return text.includes({_LOGIN_MARKER_JS_0}) || "
    f"text.includes({_LOGIN_MARKER_JS_1});\n"
    "}"
)
SCROLL_PAGE_JS = """() => {
    const nodes = document.querySelectorAll('*');
    const scrollables = Array.from(nodes).filter(el => {
        const style = getComputedStyle(el);
        return (style.overflowY === 'auto' || style.overflowY === 'scroll')
            && el.scrollHeight > el.clientHeight + 50
            && el.clientHeight > 150;
    }).sort((a, b) => b.clientHeight - a.clientHeight);
    if (!scrollables.length) return false;
    const preferred = document.querySelector('.route-scroll-container');
    const target = preferred
        && preferred.scrollHeight > preferred.clientHeight + 50
        ? preferred : scrollables[0];
    const before = target.scrollTop;
    target.scrollBy(0, Math.max(target.clientHeight, 500));
    return target.scrollTop !== before;
}"""


def query_value(url: str, key: str = "a_bogus") -> tuple[str, str | None]:
    """Return (path, decoded value) without treating '+' as a space."""
    parsed = urlsplit(url)
    for part in parsed.query.split("&"):
        name, sep, value = part.partition("=")
        if sep and unquote(name) == key:
            decoded = unquote(value)
            if decoded:
                return parsed.path, decoded
    return parsed.path, None


def load_seen(output_path: Path) -> set[tuple[str, str]]:
    seen: set[tuple[str, str]] = set()
    if not output_path.exists():
        return seen
    try:
        lines = output_path.read_text(encoding="utf-8").splitlines()
    except OSError:
        return seen
    for line in lines:
        try:
            record = json.loads(line)
        except (json.JSONDecodeError, TypeError):
            continue
        if isinstance(record, dict):
            seen.add(
                (
                    str(record.get("path", "")),
                    str(record.get("a_bogus", "")),
                )
            )
    return seen


def normalize_user_id(raw: str) -> str | None:
    """Return a folder-safe sec_user_id from an ID or profile URL."""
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
        print(
            "Invalid user ID. Enter a sec_user_id or profile URL.",
            flush=True,
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Collect all Douyin posts with an async browser session, "
            "paced batches, and highest-quality media metadata."
        )
    )
    parser.add_argument(
        "--sec-user-id",
        default="",
        help="Target sec_user_id; prompt when omitted",
    )
    parser.add_argument(
        "--url",
        default="",
        help="Optional start URL; defaults to the target user's page",
    )
    parser.add_argument(
        "--profile",
        default=str(DEFAULT_PROFILE),
        help="Persistent Edge profile directory (stores login)",
    )
    parser.add_argument(
        "--output-dir",
        default=str(DEFAULT_OUTPUT_DIR),
        help="Base output directory; results go into <base>/<user_id>/",
    )
    parser.add_argument(
        "--channel",
        default="msedge",
        choices=["msedge", "chrome"],
        help="Installed browser channel",
    )
    parser.add_argument(
        "--headless",
        action="store_true",
        help="Run without a visible window",
    )
    parser.add_argument(
        "--max-pages",
        type=int,
        default=0,
        help="Debug page limit; 0 fetches all pages",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=5,
        help="Pages per batch before a longer rest",
    )
    parser.add_argument(
        "--page-delay-min",
        type=float,
        default=2.0,
        help="Minimum random rest after a page, seconds",
    )
    parser.add_argument(
        "--page-delay-max",
        type=float,
        default=4.0,
        help="Maximum random rest after a page, seconds",
    )
    parser.add_argument(
        "--batch-rest-min",
        type=float,
        default=5.0,
        help="Minimum random rest after a batch, seconds",
    )
    parser.add_argument(
        "--batch-rest-max",
        type=float,
        default=10.0,
        help="Maximum random rest after a batch, seconds",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=1800.0,
        help="Overall time limit in seconds; 0 means unlimited",
    )
    parser.add_argument(
        "--stall-timeout",
        type=float,
        default=60.0,
        help="Stop after this many seconds without a new page; 0 disables",
    )
    parser.add_argument(
        "--login-wait",
        type=float,
        default=30.0,
        help=(
            "Seconds to wait at a login prompt; 0 waits until login "
            "completes or the window is closed"
        ),
    )
    parser.add_argument(
        "--no-auto-scroll",
        action="store_true",
        help="Do not scroll automatically",
    )
    return parser.parse_args()


def validate_args(args: argparse.Namespace) -> None:
    if args.max_pages < 0:
        raise SystemExit("--max-pages cannot be negative")
    if args.batch_size <= 0:
        raise SystemExit("--batch-size must be positive")
    ranges = (
        ("page_delay_min", "page_delay_max"),
        ("batch_rest_min", "batch_rest_max"),
    )
    for low_name, high_name in ranges:
        low = getattr(args, low_name)
        high = getattr(args, high_name)
        if low < 0 or high < 0 or low > high:
            option_low = low_name.replace("_", "-")
            option_high = high_name.replace("_", "-")
            raise SystemExit(
                f"Invalid sleep range: --{option_low} / --{option_high}"
            )
    if args.duration < 0:
        raise SystemExit("--duration cannot be negative")
    if args.stall_timeout < 0:
        raise SystemExit("--stall-timeout cannot be negative")
    if args.login_wait < 0:
        raise SystemExit("--login-wait cannot be negative")


def next_rest(
    args: argparse.Namespace,
    pages_fetched: int,
    rng: random.Random,
) -> tuple[str, float]:
    """Return a pacing label and randomized rest after fetching a page."""
    if pages_fetched % args.batch_size == 0:
        batch_no = pages_fetched // args.batch_size
        low = args.batch_rest_min
        high = args.batch_rest_max
        label = f"batch {batch_no} complete ({args.batch_size} pages)"
    else:
        low = args.page_delay_min
        high = args.page_delay_max
        label = f"page {pages_fetched} complete"
    delay = rng.uniform(low, high) if high > 0 else 0.0
    return label, delay


def format_publish_time(value: Any) -> str:
    try:
        timestamp = int(value)
        return datetime.fromtimestamp(timestamp).strftime("%Y-%m-%d %H:%M:%S")
    except (TypeError, ValueError, OverflowError, OSError):
        return ""


def _string_urls(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    return [item for item in value if isinstance(item, str) and item]


def _node_urls(node: Any) -> list[str]:
    if not isinstance(node, dict):
        return []
    return _string_urls(node.get("url_list"))


def _unique_urls(urls: list[str]) -> list[str]:
    return list(dict.fromkeys(urls))


def _to_int(value: Any) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return 0


def _video_candidates(urls: list[str]) -> list[str]:
    return [
        url
        for url in _unique_urls(urls)
        if not urlsplit(url).path.lower().endswith(AUDIO_EXTENSIONS)
    ]


def _variant_sort_key(variant: dict[str, Any]) -> tuple[bool, int, int]:
    return (
        not variant.get("fallback", False),
        variant["width"] * variant["height"],
        variant["bit_rate"],
    )


def _extract_video_variants(video: dict[str, Any]) -> list[dict[str, Any]]:
    """Return real video variants ordered from highest to lowest quality."""
    if not isinstance(video, dict):
        return []
    variants: list[dict[str, Any]] = []
    seen_urls: set[str] = set()
    bit_rates = [
        item
        for item in (video.get("bit_rate") or [])
        if isinstance(item, dict)
    ]
    has_mp4 = any(
        str(item.get("format") or "").lower() == "mp4" for item in bit_rates
    )

    for item in bit_rates:
        fmt = str(item.get("format") or "").lower()
        if fmt == "dash" and has_mp4:
            continue
        node = item.get("play_addr")
        if not isinstance(node, dict):
            node = {}
        urls = [
            url
            for url in _video_candidates(_node_urls(node))
            if url not in seen_urls
        ]
        if not urls:
            continue
        seen_urls.update(urls)
        is_h265 = item.get("is_h265") or item.get("is_bytevc1")
        variants.append(
            {
                "urls": urls,
                "width": _to_int(node.get("width")),
                "height": _to_int(node.get("height")),
                "bit_rate": _to_int(item.get("bit_rate")),
                "fallback": False,
                "codec": "h265" if is_h265 else "h264",
                "format": fmt or "mp4",
                "gear_name": item.get("gear_name") or "",
                "quality_type": item.get("quality_type"),
                "fps": item.get("FPS"),
                "hdr_bit": item.get("HDR_bit") or item.get("HDR_type") or "",
            }
        )

    variants.sort(key=_variant_sort_key, reverse=True)

    # Direct addresses are only fallbacks when bit_rate did not cover them.
    direct_keys = (
        "play_addr",
        "play_addr_h264",
        "play_addr_265",
        "download_addr",
    )
    for key in direct_keys:
        node = video.get(key)
        if not isinstance(node, dict):
            node = {}
        urls = [
            url
            for url in _video_candidates(_node_urls(node))
            if url not in seen_urls
        ]
        if not urls:
            continue
        seen_urls.update(urls)
        if key == "play_addr_265":
            codec = "h265"
        elif key in ("play_addr_h264", "play_addr"):
            codec = "h264"
        else:
            codec = "unknown"
        variants.append(
            {
                "urls": urls,
                "width": _to_int(node.get("width")),
                "height": _to_int(node.get("height")),
                "bit_rate": 0,
                "fallback": True,
                "codec": codec,
                "format": "direct",
                "gear_name": key,
                "quality_type": None,
                "fps": None,
                "hdr_bit": "",
            }
        )
    return variants


def _best_video_urls(variants: list[dict[str, Any]]) -> list[str]:
    return _unique_urls(
        [url for variant in variants for url in variant.get("urls", [])]
    )


def _rank_image_urls(urls: list[str]) -> list[str]:
    """Prefer full-resolution JPEG/PNG over compressed WebP previews."""

    def rank(url: str) -> int:
        ext = Path(unquote(urlsplit(url).path)).suffix.lower()
        if ext in (".jpeg", ".jpg"):
            return 0
        if ext == ".png":
            return 1
        if ext == ".webp":
            return 2
        return 3

    return sorted(_unique_urls(urls), key=rank)


def _preferred_image_urls(
    image: dict[str, Any],
) -> tuple[str, list[str], str]:
    """Return (best URL, all candidates, alternate download URL)."""
    if not isinstance(image, dict):
        return "", [], ""
    watermark_free = _rank_image_urls(
        _string_urls(image.get("watermark_free_download_url_list"))
    )
    display = _rank_image_urls(_string_urls(image.get("url_list")))
    download = _rank_image_urls(_string_urls(image.get("download_url_list")))
    candidates = _unique_urls(watermark_free + display + download)
    alternate = watermark_free or download or display
    return (
        candidates[0] if candidates else "",
        candidates,
        alternate[0] if alternate else "",
    )


def parse_aweme(aweme: dict[str, Any]) -> dict[str, Any]:
    video = aweme.get("video")
    if not isinstance(video, dict):
        video = {}
    images = [
        item for item in (aweme.get("images") or []) if isinstance(item, dict)
    ]
    image_urls: list[str] = []
    image_download_urls: list[str] = []
    image_url_candidates: list[list[str]] = []
    live_video_variants: list[dict[str, Any]] = []
    for image in images:
        best_url, candidates, download_url = _preferred_image_urls(image)
        image_url_candidates.append(candidates)
        if best_url:
            image_urls.append(best_url)
        if download_url:
            image_download_urls.append(download_url)
        image_video = image.get("video")
        if isinstance(image_video, dict):
            live_video_variants.extend(_extract_video_variants(image_video))
    live_video_variants.sort(key=_variant_sort_key, reverse=True)
    live_video_urls = _best_video_urls(live_video_variants)
    if images:
        post_type = "live_photo" if live_video_urls else "image"
        video_urls: list[str] = []
        video_variants: list[dict[str, Any]] = []
    else:
        post_type = "video"
        video_variants = _extract_video_variants(video)
        video_urls = _best_video_urls(video_variants)

    cover_urls = _unique_urls(
        _node_urls(video.get("cover")) + _node_urls(video.get("origin_cover"))
    )
    music = aweme.get("music")
    if not isinstance(music, dict):
        music = {}
    music_urls = _unique_urls(_node_urls(music.get("play_url")))
    author = aweme.get("author")
    if not isinstance(author, dict):
        author = {}
    statistics = aweme.get("statistics")
    if not isinstance(statistics, dict):
        statistics = {}
    return {
        "video_id": str(aweme.get("aweme_id") or ""),
        "title": aweme.get("desc") or FALLBACK_TITLE,
        "author_name": author.get("nickname") or "",
        "post_type": post_type,
        "aweme_type": aweme.get("aweme_type"),
        "image_count": len(images),
        "video_urls": video_urls,
        "video_variants": video_variants,
        "live_video_urls": live_video_urls,
        "live_video_variants": live_video_variants,
        "cover_urls": cover_urls,
        "image_urls": image_urls,
        "image_download_urls": image_download_urls,
        "image_url_candidates": image_url_candidates,
        "music_urls": music_urls,
        "like_count": statistics.get("digg_count") or 0,
        "publish_time": format_publish_time(aweme.get("create_time")),
    }


def save_results(
    output_dir: Path,
    sec_user_id: str,
    pages_fetched: int,
    videos: list[dict[str, Any]],
) -> tuple[Path, Path]:
    json_path = output_dir / "douyin_videos.json"
    csv_path = output_dir / "douyin_videos.csv"
    payload = {
        "collected_at": datetime.now()
        .astimezone()
        .isoformat(timespec="seconds"),
        "sec_user_id": sec_user_id,
        "api_path": API_PATH,
        "pages_fetched": pages_fetched,
        "video_count": len(videos),
        "videos": videos,
    }
    json_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    rows = []
    for item in videos:
        row = {}
        for field in CSV_FIELDS:
            value = item.get(field, "")
            if isinstance(value, list):
                value = " | ".join(value)
            row[field] = value
        rows.append(row)
    with csv_path.open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=CSV_FIELDS)
        writer.writeheader()
        writer.writerows(rows)
    return json_path, csv_path


async def run(args: argparse.Namespace) -> int:
    validate_args(args)
    profile_dir = Path(args.profile).expanduser().resolve()
    output_dir = Path(args.output_dir).expanduser().resolve()
    profile_dir.mkdir(parents=True, exist_ok=True)
    output_dir.mkdir(parents=True, exist_ok=True)

    raw_user_id = args.sec_user_id.strip()
    if not raw_user_id and args.url:
        raw_user_id = normalize_user_id(args.url) or ""
    sec_user_id = normalize_user_id(raw_user_id) if raw_user_id else None
    if not sec_user_id:
        if raw_user_id:
            raise SystemExit("Invalid user ID or profile URL.")
        sec_user_id = ask_user_id()
    args.sec_user_id = sec_user_id
    user_output_dir = output_dir / sec_user_id
    user_output_dir.mkdir(parents=True, exist_ok=True)
    start_url = args.url or f"https://www.douyin.com/user/{sec_user_id}"

    rng = random.SystemRandom()
    loop = asyncio.get_running_loop()
    a_bogus_path = user_output_dir / "a_bogus.jsonl"
    seen_a_bogus = load_seen(a_bogus_path)
    captured_bogus = 0
    api_requests = 0
    api_responses_seen = 0
    pending_responses: deque[Response] = deque()
    videos_by_id: dict[str, dict[str, Any]] = {}
    seen_cursors: set[str] = set()
    pages_fetched = 0
    exhausted = False
    exhausted_reason = ""
    stop_reason = ""
    json_path = user_output_dir / "douyin_videos.json"
    csv_path = user_output_dir / "douyin_videos.csv"

    print(f"Profile: {profile_dir}", flush=True)
    print(f"User ID: {sec_user_id}", flush=True)
    print(f"Output folder: {user_output_dir}", flush=True)
    print(f"Target URL: {start_url}", flush=True)
    if args.max_pages == 0:
        page_mode = "all pages"
    else:
        page_mode = f"max {args.max_pages} pages"
    print(
        f"Mode: async; {page_mode}; batch={args.batch_size} pages; "
        f"rest={args.page_delay_min:g}-{args.page_delay_max:g}s; "
        f"batch rest={args.batch_rest_min:g}-{args.batch_rest_max:g}s",
        flush=True,
    )

    async with async_playwright() as playwright:
        context = await playwright.chromium.launch_persistent_context(
            user_data_dir=str(profile_dir),
            channel=args.channel,
            headless=args.headless,
            no_viewport=True,
            args=["--no-first-run", "--no-default-browser-check"],
        )
        try:
            if context.pages:
                page = context.pages[0]
            else:
                page = await context.new_page()

            def on_request(request: Any) -> None:
                nonlocal captured_bogus, api_requests
                parsed = urlsplit(request.url)
                if API_PATH not in parsed.path:
                    return
                api_requests += 1
                path, value = query_value(request.url)
                if not value:
                    print(f"[request] {path} (no a_bogus)", flush=True)
                    return
                captured_bogus += 1
                print(f"[a_bogus] {path} length={len(value)}", flush=True)
                key = (path, value)
                if key in seen_a_bogus:
                    return
                seen_a_bogus.add(key)
                record = {
                    "captured_at": datetime.now()
                    .astimezone()
                    .isoformat(timespec="seconds"),
                    "path": path,
                    "length": len(value),
                    "a_bogus": value,
                }
                with a_bogus_path.open("a", encoding="utf-8") as output:
                    output.write(json.dumps(record, ensure_ascii=False) + "\n")

            def on_response(response: Response) -> None:
                nonlocal api_responses_seen
                if API_PATH in urlsplit(response.url).path:
                    api_responses_seen += 1
                    pending_responses.append(response)

            context.on("request", on_request)
            context.on("response", on_response)

            if args.headless:
                print("Headless mode enabled.", flush=True)
            else:
                print(
                    "Complete any login or verification step in the Edge "
                    "window. The script will continue automatically.",
                    flush=True,
                )

            try:
                await page.goto(
                    start_url,
                    wait_until="domcontentloaded",
                    timeout=45000,
                )
            except PlaywrightError as exc:
                first_line = str(exc).splitlines()[0] if str(exc) else ""
                print(
                    f"Navigation note: {type(exc).__name__}: {first_line}",
                    flush=True,
                )

            started_at = loop.time()
            deadline = (
                started_at + args.duration if args.duration > 0 else None
            )
            next_scroll_at: float | None = started_at + INITIAL_SCROLL_DELAY
            last_scroll_at = 0.0
            last_progress_at: float | None = None
            login_wall_since: float | None = None

            try:
                while True:
                    now = loop.time()
                    if deadline is not None and now >= deadline:
                        stop_reason = (
                            f"overall time limit {args.duration:g}s reached"
                        )
                        break

                    # Parse and save each completed response in arrival order.
                    while pending_responses:
                        if exhausted:
                            break
                        if (
                            args.max_pages > 0
                            and pages_fetched >= args.max_pages
                        ):
                            break
                        response = pending_responses.popleft()
                        status = response.status
                        parsed_url = urlsplit(response.url)
                        cursor = (
                            parse_qs(parsed_url.query).get("max_cursor")
                            or [""]
                        )[0]
                        if status != 200:
                            print(
                                f"[response] HTTP {status} cursor={cursor!r}; "
                                "skipped",
                                flush=True,
                            )
                            continue
                        try:
                            data = await response.json()
                        except Exception as exc:
                            print(
                                "[response] failed to parse JSON: "
                                f"{type(exc).__name__}; skipped",
                                flush=True,
                            )
                            continue
                        if (
                            not isinstance(data, dict)
                            or cursor in seen_cursors
                        ):
                            continue
                        seen_cursors.add(cursor)
                        pages_fetched += 1
                        last_progress_at = loop.time()
                        aweme_list = data.get("aweme_list") or []
                        if not aweme_list:
                            exhausted = True
                            code = data.get("status_code")
                            exhausted_reason = (
                                f"empty aweme_list at page {pages_fetched} "
                                f"(status_code={code!r})"
                            )
                            print(
                                f"[page {pages_fetched}] no posts returned "
                                f"(status_code={code!r}).",
                                flush=True,
                            )
                            break
                        for aweme in aweme_list:
                            if not isinstance(aweme, dict):
                                continue
                            item = parse_aweme(aweme)
                            if item["video_id"]:
                                videos_by_id.setdefault(
                                    item["video_id"],
                                    item,
                                )

                        json_path, csv_path = await asyncio.to_thread(
                            save_results,
                            user_output_dir,
                            args.sec_user_id,
                            pages_fetched,
                            list(videos_by_id.values()),
                        )
                        has_more = data.get("has_more")
                        print(
                            f"[page {pages_fetched}] {len(aweme_list)} posts, "
                            f"total unique={len(videos_by_id)}, "
                            f"has_more={has_more!r} (saved)",
                            flush=True,
                        )
                        has_more_text = str(has_more).lower()
                        if has_more_text in ("0", "false", "none"):
                            exhausted = True
                            exhausted_reason = (
                                f"has_more={has_more!r} "
                                f"at page {pages_fetched}"
                            )
                            break
                        if (
                            args.max_pages > 0
                            and pages_fetched >= args.max_pages
                        ):
                            break
                        label, delay = next_rest(args, pages_fetched, rng)
                        print(
                            f"[pace] {label}: resting {delay:.1f}s before "
                            "the next page.",
                            flush=True,
                        )
                        next_scroll_at = loop.time() + delay
                        last_scroll_at = 0.0

                    if exhausted:
                        stop_reason = exhausted_reason
                        break
                    if args.max_pages > 0 and pages_fetched >= args.max_pages:
                        stop_reason = f"page limit {args.max_pages} reached"
                        break

                    # Waiting for the user to log in is not a stall.
                    if (
                        last_progress_at is not None
                        and args.stall_timeout > 0
                        and login_wall_since is None
                        and loop.time() - last_progress_at
                        >= args.stall_timeout
                    ):
                        stop_reason = (
                            f"no new page for {args.stall_timeout:g}s "
                            f"after page {pages_fetched}"
                        )
                        break

                    now = loop.time()
                    request_in_flight = api_requests > api_responses_seen
                    auto_ready = (
                        not args.no_auto_scroll
                        and pages_fetched > 0
                        and next_scroll_at is not None
                        and now >= next_scroll_at
                        and not pending_responses
                        and not request_in_flight
                    )
                    if auto_ready:
                        login_wall = False
                        try:
                            if not page.is_closed():
                                login_wall = bool(
                                    await page.evaluate(LOGIN_WALL_JS)
                                )
                        except PlaywrightError:
                            login_wall = False
                        if login_wall:
                            if login_wall_since is None:
                                login_wall_since = now
                                if args.login_wait == 0:
                                    wait_text = "until login completes"
                                else:
                                    wait_text = f"up to {args.login_wait:g}s"
                                print(
                                    "[login] Login required for more pages. "
                                    "Log in in the visible Edge window; "
                                    f"waiting {wait_text}.",
                                    flush=True,
                                )
                            elif (
                                args.login_wait > 0
                                and now - login_wall_since >= args.login_wait
                            ):
                                stop_reason = (
                                    "login prompt blocked further pages; "
                                    f"stopped after {args.login_wait:g}s wait"
                                )
                                print(
                                    "[login] Login wait expired; closing.",
                                    flush=True,
                                )
                                break
                        elif now - last_scroll_at >= SCROLL_COOLDOWN:
                            if login_wall_since is not None:
                                last_progress_at = loop.time()
                            login_wall_since = None
                            try:
                                await page.evaluate(SCROLL_PAGE_JS)
                            except PlaywrightError:
                                pass
                            last_scroll_at = loop.time()
                    elif (
                        not args.no_auto_scroll
                        and next_scroll_at is not None
                        and now >= next_scroll_at
                        and not pending_responses
                        and not request_in_flight
                    ):
                        login_wall_since = None

                    try:
                        if not context.pages or all(
                            item.is_closed() for item in context.pages
                        ):
                            stop_reason = "browser window was closed"
                            break
                        await asyncio.sleep(POLL_INTERVAL)
                    except PlaywrightError as exc:
                        stop_reason = (
                            "browser window is no longer available "
                            f"({type(exc).__name__})"
                        )
                        break
            except KeyboardInterrupt:
                stop_reason = "interrupted by user"

            print("", flush=True)
            print(
                f"Collection stopped: {stop_reason or 'unknown reason'}",
                flush=True,
            )
        finally:
            try:
                await context.close()
            except PlaywrightError:
                pass

    videos = list(videos_by_id.values())
    if videos:
        json_path, csv_path = await asyncio.to_thread(
            save_results,
            user_output_dir,
            args.sec_user_id,
            pages_fetched,
            videos,
        )
    print("", flush=True)
    print(
        f"API requests seen: {api_requests}; "
        f"a_bogus values seen: {captured_bogus}",
        flush=True,
    )
    print(
        f"Pages parsed: {pages_fetched}; unique posts: {len(videos)}",
        flush=True,
    )
    type_counts: dict[str, int] = {}
    for item in videos:
        kind = str(item.get("post_type", "unknown"))
        type_counts[kind] = type_counts.get(kind, 0) + 1
    print(f"Post types: {type_counts}", flush=True)
    print(f"JSON: {json_path}", flush=True)
    print(f"CSV:  {csv_path}", flush=True)
    print(f"a_bogus log: {a_bogus_path}", flush=True)
    if not videos:
        print(
            "No posts collected. Check login state and whether the page "
            "loaded normally.",
            flush=True,
        )
        return 1
    print(f"Posts ({len(videos)} total):", flush=True)
    for item in videos:
        title = str(item["title"]).replace("\r", " ").replace("\n", " ")
        print(
            f"  - {item['video_id']} | {item.get('post_type')} | {title}",
            flush=True,
        )
    if not exhausted:
        print(
            "WARNING: collection ended before has_more=0; "
            "saved data is partial.",
            flush=True,
        )
        return 2
    print(f"All pages collected: {exhausted_reason}.", flush=True)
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
