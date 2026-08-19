import asyncio
import logging
import os
import re
import time
import yt_dlp
from contextlib import suppress
from dataclasses import dataclass
from urllib.parse import parse_qs, urlparse
from typing import Any, AsyncIterator

import aiohttp
from aiohttp import ClientConnectionError, ClientConnectorError, ClientOSError, ClientPayloadError, ServerDisconnectedError
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

import diskcache as dc  # নতুন লাইব্রেরি ইম্পোর্ট করা হলো

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("youtube_proxy")


app = FastAPI(
    title="YouTube Production Proxy Streamer",
    description="High-performance asynchronous streaming proxy using FastAPI, aiohttp, yt-dlp and DiskCache",
    version="3.1.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

COOKIES_PATH = os.getenv("COOKIES_PATH", "/opt/ytproxy/cookies.txt")
CACHE_EXPIRE_SECONDS = 3600
STREAM_CHUNK_SIZE = 512 * 1024
RETRYABLE_UPSTREAM_STATUSES = {403, 404, 410}
VALID_QUALITIES = {360, 480, 720}
YTDLP_MAX_CONCURRENT = 4
YTDLP_SEMAPHORE = asyncio.Semaphore(YTDLP_MAX_CONCURRENT)
YTDLP_TIMEOUT_SECONDS = 25
STREAM_MAX_RETRIES = 2


class UpstreamConnectError(Exception):
    """সংযোগ স্থাপনেই ব্যর্থতা (timeout/connection reset ইত্যাদি) — সাধারণত মানে হলো
    ক্যাশ করা direct URL এখন dead/unreachable (যেমন IPv6 route ব্ল্যাকহোল), তাই
    ক্যাশ ইনভ্যালিড করে নতুন করে extract করা উচিত।"""

    def __init__(self, message: str, status_code: int = 502):
        super().__init__(message)
        self.status_code = status_code

# প্রো-অ্যাক্টিভ ক্যাশিং এর কনফিগারেশন
REFRESH_THRESHOLD_SECONDS = 300   # এক্সপায়ার হওয়ার ৫ মিনিট আগে রিফ্রেশ হবে
ACTIVE_THRESHOLD_SECONDS = 3600   # যেসব ভিডিও গত ১ ঘণ্টার মধ্যে দেখা হয়েছে

@dataclass
class CacheEntry:
    url: str
    timestamp: float
    expires_at: float
    last_accessed: float = 0.0  # নতুন ফিল্ড যুক্ত করা হয়েছে


# DiskCache ইনিশিয়ালাইজেশন
CACHE_DIR = os.getenv("CACHE_DIR", "/opt/ytproxy/cache")
URL_CACHE = dc.Cache(
    CACHE_DIR,
    sqlite_journal_mode="wal",
    sqlite_synchronous=1
)

LOCKS: dict[str, asyncio.Lock] = {}
LOCKS_GUARD = asyncio.Lock()

SESSION: aiohttp.ClientSession | None = None
START_TIME = time.monotonic()
ACTIVE_STREAMS = 0
ACTIVE_STREAMS_LOCK = asyncio.Lock()
CLEANUP_TASK: asyncio.Task | None = None
CLEANUP_STOP_EVENT = asyncio.Event()


def _cache_key(video_id: str, quality: int) -> str:
    return f"{video_id}:{quality}"


def _normalize_quality(quality: int) -> int:
    try:
        quality = int(quality)
    except (TypeError, ValueError):
        return 720

    return quality if quality in VALID_QUALITIES else 720


def _select_format(quality: int) -> str:
    return (
        f"best[height<={quality}][ext=mp4]/"
        f"best[height<={quality}]/"
        "18"
    )


async def _get_lock(key: str) -> asyncio.Lock:
    async with LOCKS_GUARD:
        lock = LOCKS.get(key)
        if lock is None:
            lock = asyncio.Lock()
            LOCKS[key] = lock
        return lock


def _get_cache_entry(key: str) -> str | None:
    entry = URL_CACHE.get(key)
    if not entry:
        logger.info("cache_miss key=%s reason=missing", key)
        return None

    if time.time() >= entry.expires_at:
        logger.info("cache_miss key=%s reason=expired expires_at=%s", key, entry.expires_at)
        URL_CACHE.delete(key)
        return None

    # অ্যাক্সেস টাইম আপডেট করা
    entry.last_accessed = time.time()
    ttl = max(0, entry.expires_at - time.time())
    URL_CACHE.set(key, entry, expire=ttl)

    logger.info("cache_hit key=%s", key)
    return entry.url


def _clear_cache_entry(key: str) -> None:
    if key in URL_CACHE:
        URL_CACHE.delete(key)
        logger.info("cache_cleared key=%s", key)


def _store_cache_entry(key: str, entry: CacheEntry) -> None:
    ttl = max(0, entry.expires_at - time.time())
    URL_CACHE.set(key, entry, expire=ttl)
    logger.info("cache_stored key=%s expires_in=%.0fs", key, ttl)


async def _cleanup_unused_locks() -> None:
    async with LOCKS_GUARD:
        unused_keys = [key for key, lock in LOCKS.items() if key not in URL_CACHE and not lock.locked()]
        for key in unused_keys:
            LOCKS.pop(key, None)
        if unused_keys:
            logger.info("lock_cleanup removed=%d", len(unused_keys))


async def _auto_refresh_cache_loop() -> None:
    """ব্যাকগ্রাউন্ডে ক্যাশ রিফ্রেশ এবং ক্লিনআপ করার ফাংশন"""
    while not CLEANUP_STOP_EVENT.is_set():
        try:
            now = time.time()
            keys_to_refresh = []
            
            # Diskcache এর এক্সপায়ার হওয়া ডেটা ক্লিন করা
            removed_count = URL_CACHE.expire()
            if removed_count:
                logger.info("cache_cleanup removed=%d", removed_count)
                
            await _cleanup_unused_locks()
            
            # অ্যাক্টিভ ইউ-আর-এল চেক করে রিফ্রেশ ট্রিগার করা
            for key in list(URL_CACHE.iterkeys()):
                entry = URL_CACHE.get(key)
                if not entry:
                    continue
                    
                time_left = entry.expires_at - now
                time_since_last_access = now - entry.last_accessed
                
                if 0 < time_left < REFRESH_THRESHOLD_SECONDS and time_since_last_access < ACTIVE_THRESHOLD_SECONDS:
                    keys_to_refresh.append(key)

            for key in keys_to_refresh:
                parts = key.split(":")
                if len(parts) == 2:
                    video_id, quality = parts[0], int(parts[1])
                    logger.info("proactive_refresh_triggered video_id=%s quality=%s", video_id, quality)
                    asyncio.create_task(extract_direct_url(video_id, quality, force_refresh=True))
            
            await asyncio.wait_for(CLEANUP_STOP_EVENT.wait(), timeout=60)
            
        except asyncio.TimeoutError:
            pass 
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.error("auto_refresh_loop_error: %s", e)
            await asyncio.sleep(60)


async def _increment_active_streams() -> None:
    global ACTIVE_STREAMS
    async with ACTIVE_STREAMS_LOCK:
        ACTIVE_STREAMS += 1


async def _decrement_active_streams() -> None:
    global ACTIVE_STREAMS
    async with ACTIVE_STREAMS_LOCK:
        ACTIVE_STREAMS = max(0, ACTIVE_STREAMS - 1)


# force_refresh প্যারামিটার যুক্ত করা হয়েছে
async def extract_direct_url(video_id: str, quality: int = 720, force_refresh: bool = False) -> str:
    quality = _normalize_quality(quality)
    key = _cache_key(video_id, quality)

    if not force_refresh:
        cached_url = _get_cache_entry(key)
        if cached_url:
            return cached_url

    lock = await _get_lock(key)
    async with lock:
        if not force_refresh:
            cached_url = _get_cache_entry(key)
            if cached_url:
                return cached_url

        format_query = _select_format(quality)

        logger.info(
            "extraction_start video_id=%s quality=%s force_refresh=%s",
            video_id,
            quality,
            force_refresh
        )

        async with YTDLP_SEMAPHORE:
            try:
                opts = {
                    "quiet": True,
                    "no_warnings": True,
                    "extractor_args": {
                        "youtube": {
                            "player_client": ["mweb"]
                        }
                    },
                    "format": format_query,
                }

                opts["cookiefile"] = COOKIES_PATH

                url = f"https://www.youtube.com/watch?v={video_id}"

                loop = asyncio.get_running_loop()

                def extract():
                    with yt_dlp.YoutubeDL(opts) as ydl:
                        info = ydl.extract_info(url, download=False)
                        return info.get("url", "")

                direct_url = await asyncio.wait_for(
                    loop.run_in_executor(None, extract),
                    timeout=YTDLP_TIMEOUT_SECONDS,
                )

            except asyncio.TimeoutError as exc:
                logger.error(
                    "extraction_timeout video_id=%s quality=%s timeout=%s",
                    video_id,
                    quality,
                    YTDLP_TIMEOUT_SECONDS,
                )
                raise HTTPException(
                    status_code=504,
                    detail="yt-dlp extraction timed out",
                ) from exc

            except yt_dlp.utils.DownloadError as exc:
                logger.error(
                    "extraction_failure video_id=%s quality=%s error=%s",
                    video_id,
                    quality,
                    exc,
                )
                raise HTTPException(
                    status_code=500,
                    detail=str(exc),
                ) from exc

            except Exception as exc:
                logger.exception(
                    "extraction_failure video_id=%s quality=%s",
                    video_id,
                    quality,
                )
                raise HTTPException(
                    status_code=500,
                    detail="Failed to extract direct URL",
                ) from exc

            if not direct_url:
                logger.error(
                    "extraction_failure video_id=%s quality=%s error=no-url",
                    video_id,
                    quality,
                )
                raise HTTPException(
                    status_code=500,
                    detail="Direct URL not found",
                )

        expires_at = _extract_url_expiry(direct_url)
        now = time.time()

        _store_cache_entry(
            key,
            CacheEntry(
                url=direct_url,
                timestamp=now,
                expires_at=expires_at,
                last_accessed=now,
            ),
        )

        logger.info(
            "extraction_success video_id=%s quality=%s",
            video_id,
            quality,
        )

        return direct_url

async def _open_upstream(direct_url: str, request_headers: dict[str, str]) -> aiohttp.ClientResponse:
    if SESSION is None:
        raise HTTPException(status_code=500, detail="HTTP session not initialized")

    timeout = aiohttp.ClientTimeout(total=None, sock_connect=15, sock_read=None)
    try:
        upstream_headers = {
            "User-Agent": request_headers.get(
            "User-Agent",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/151.0.0.0 Safari/537.36",
        ),
            "Accept": request_headers.get("Accept", "*/*"),
            "Referer": "https://www.youtube.com/",
        }

        if "Range" in request_headers:
            upstream_headers["Range"] = request_headers["Range"]

        return await SESSION.get(
            direct_url,
            headers=upstream_headers,
            timeout=timeout,
            allow_redirects=True,
        )
    except asyncio.TimeoutError as exc:
        logger.exception("upstream_open_timeout url=%s", direct_url)
        raise UpstreamConnectError("Upstream connection timed out", status_code=504) from exc
    except aiohttp.ClientError as exc:
        logger.exception("upstream_open_client_error url=%s", direct_url)
        raise UpstreamConnectError("Upstream connection failed", status_code=502) from exc
    except OSError as exc:
        logger.exception("upstream_open_os_error url=%s", direct_url)
        raise UpstreamConnectError("Upstream connection failed", status_code=502) from exc


def _response_headers(upstream: aiohttp.ClientResponse) -> dict[str, str]:
    headers: dict[str, str] = {}
    for header_name in (
        "Accept-Ranges",
        "Content-Range",
        "Content-Type",
        "ETag",
        "Last-Modified",
        "Cache-Control",
    ):
        value = upstream.headers.get(header_name)
        if value is not None:
            headers[header_name] = value
    return headers


def _extract_url_expiry(direct_url: str) -> float:
    parsed = urlparse(direct_url)
    query = parse_qs(parsed.query)
    for candidate in ("expire", "expires", "exp"):
        value_list = query.get(candidate)
        if not value_list:
            continue
        value = value_list[0]
        if not value:
            continue
        with suppress(ValueError):
            numeric = int(value)
            if numeric > 10_000_000_000:
                numeric /= 1000.0
            if numeric > 0:
                return float(numeric)

    with suppress(ValueError):
        match = re.search(r"(?:expire|expires|exp)=(\d{10,13})", direct_url)
        if match:
            numeric = int(match.group(1))
            if numeric > 10_000_000_000:
                numeric /= 1000.0
            return float(numeric)

    return time.time() + CACHE_EXPIRE_SECONDS


def _parse_range_header(range_header: str | None) -> tuple[int | None, int | None]:
    if not range_header:
        return None, None
    match = re.match(r"bytes=(\d*)-(\d*)", range_header.strip())
    if not match:
        return None, None
    start_raw, end_raw = match.groups()
    start = int(start_raw) if start_raw else None
    end = int(end_raw) if end_raw else None
    return start, end


def _build_retry_range_header(
    original_range: str | None,
    bytes_sent: int,
) -> str | None:
    start, end = _parse_range_header(original_range)
    if start is None and end is None and bytes_sent <= 0:
        return original_range

    retry_start = (start or 0) + bytes_sent if start is not None else bytes_sent
    if retry_start < 0:
        retry_start = 0

    if end is not None and end >= retry_start:
        return f"bytes={retry_start}-{end}"
    return f"bytes={retry_start}-"

def _expected_retry_offset(
    original_range: str |None,
    bytes_sent: int,
) -> int:
    start, _ = _parse_range_header(original_range)
    return (start or 0) + bytes_sent

def _parse_content_range_start(content_range: str | None) -> int | None:
    if not content_range:
        return None
    match = re.match(r"bytes\s+(\d+)-(\d+)/(?:\d+|\*)", content_range.strip())
    if not match:
        return None
    return int(match.group(1))


def _retryable_stream_error(exc: Exception) -> bool:
    return isinstance(
        exc,
        (
            ClientPayloadError,
            ServerDisconnectedError,
            ClientConnectionError,
            ClientConnectorError,
            ClientOSError,
            ConnectionResetError,
        ),
    )


async def _build_upstream_response(
    video_id: str,
    quality: int,
    request_headers: dict[str, str],
) -> tuple[aiohttp.ClientResponse, str]:
    cache_key = _cache_key(video_id, quality)
    direct_url = await extract_direct_url(video_id, quality)

    try:
        upstream = await _open_upstream(direct_url, request_headers)
    except UpstreamConnectError as exc:
        # ক্যাশ করা URL-এ কানেক্টই করা যাচ্ছে না (timeout/reset ইত্যাদি) —
        # সম্ভবত dead/unreachable edge, তাই ক্যাশ ইনভ্যালিড করে ফ্রেশ URL দিয়ে একবার রিট্রাই
        logger.info(
            "upstream_connect_retry video_id=%s quality=%s reason=%s",
            video_id,
            quality,
            exc,
        )
        _clear_cache_entry(cache_key)
        direct_url = await extract_direct_url(video_id, quality, force_refresh=True)
        try:
            upstream = await _open_upstream(direct_url, request_headers)
        except UpstreamConnectError as retry_exc:
            logger.error(
                "upstream_connect_failure video_id=%s quality=%s reason=%s",
                video_id,
                quality,
                retry_exc,
            )
            raise HTTPException(
                status_code=retry_exc.status_code,
                detail="Upstream connection failed after retry",
            ) from retry_exc

    if upstream.status in RETRYABLE_UPSTREAM_STATUSES:
        logger.info(
            "upstream_retry video_id=%s quality=%s status=%s",
            video_id,
            quality,
            upstream.status,
        )
        await upstream.release()
        _clear_cache_entry(cache_key)
        direct_url = await extract_direct_url(video_id, quality, force_refresh=True)
        try:
            upstream = await _open_upstream(direct_url, request_headers)
        except UpstreamConnectError as retry_exc:
            logger.error(
                "upstream_connect_failure video_id=%s quality=%s reason=%s",
                video_id,
                quality,
                retry_exc,
            )
            raise HTTPException(
                status_code=retry_exc.status_code,
                detail="Upstream connection failed after retry",
            ) from retry_exc

    if upstream.status in RETRYABLE_UPSTREAM_STATUSES:
        status = upstream.status
        body = await upstream.text()
        await upstream.release()
        logger.error(
            "upstream_failure video_id=%s quality=%s status=%s body=%s",
            video_id,
            quality,
            status,
            body[:500],
        )
        raise HTTPException(status_code=status, detail="Upstream stream unavailable")

    return upstream, direct_url


@app.on_event("startup")
async def startup() -> None:
    global SESSION, CLEANUP_TASK

    connector = aiohttp.TCPConnector(
        limit=500,
        limit_per_host=200,
        keepalive_timeout=60,
        enable_cleanup_closed=True,
        ttl_dns_cache=600,
    )
    SESSION = aiohttp.ClientSession(
        connector=connector,
        trust_env=False,
        auto_decompress=False,
        raise_for_status=False,
    )
    CLEANUP_STOP_EVENT.clear()
    
    # নতুন প্রো-অ্যাক্টিভ লুপটি স্টার্ট করা হলো
    CLEANUP_TASK = asyncio.create_task(_auto_refresh_cache_loop())
    logger.info("startup_complete with proactive caching")


@app.on_event("shutdown")
async def shutdown() -> None:
    global SESSION, CLEANUP_TASK

    CLEANUP_STOP_EVENT.set()
    if CLEANUP_TASK:
        CLEANUP_TASK.cancel()
        with suppress(asyncio.CancelledError):
            await CLEANUP_TASK
        CLEANUP_TASK = None

    if SESSION is not None:
        await SESSION.close()
        SESSION = None
        
    URL_CACHE.close()

    logger.info("shutdown_complete")


@app.get("/")
async def root() -> dict[str, str]:
    return {
        "status": "running",
        "message": "FastAPI Production Proxy Running",
    }


@app.get("/health")
async def health() -> dict[str, Any]:
    return {
        "status": "ok",
        "uptime_seconds": int(time.monotonic() - START_TIME),
    }


@app.get("/stats")
async def stats() -> dict[str, Any]:
    active_streams = ACTIVE_STREAMS
    connector_status: dict[str, Any] | None = None
    if SESSION is not None:
        connector = SESSION.connector
        if connector is not None:
            connector_status = {
                "closed": connector.closed,
                "limit": connector.limit,
                "limit_per_host": connector.limit_per_host,
                "acquired": len(connector._acquired),
                "available": sum(len(v) for v in connector._conns.values()),
            }

    return {
        "uptime_seconds": int(time.monotonic() - START_TIME),
        "active_streams": active_streams,
        "cache_size": len(URL_CACHE),  # আপডেট করা হয়েছে
        "active_locks": len(LOCKS),
        "aiohttp_connector": connector_status,
    }


@app.get("/api/direct-url")
async def direct_url(
    videoId: str = Query(..., min_length=11, max_length=11),
    quality: int = Query(720),
) -> dict[str, Any]:
    quality = _normalize_quality(quality)
    url = await extract_direct_url(videoId, quality)
    return {
        "success": True,
        "videoId": videoId,
        "quality": quality,
        "url": url,
    }


@app.get("/api/stream")
async def stream_video(
    request: Request,
    videoId: str = Query(..., min_length=11, max_length=11),
    quality: int = Query(720),
) -> StreamingResponse:
    quality = _normalize_quality(quality)
    range_header = request.headers.get("Range")
    request_headers: dict[str, str] = {}
    if range_header:
        request_headers["Range"] = range_header
    user_agent = request.headers.get("User-Agent")
    if user_agent:
        request_headers["User-Agent"] = user_agent
    accept = request.headers.get("Accept")
    if accept:
        request_headers["Accept"] = accept

    upstream: aiohttp.ClientResponse | None = None
    try:
        original_range = request.headers.get("Range")
        upstream, direct_url = await _build_upstream_response(videoId, quality, request_headers)
        response_headers = _response_headers(upstream)
        status_code = upstream.status
        original_content_type = upstream.headers.get("Content-Type")
        original_accept_ranges = upstream.headers.get("Accept-Ranges")
        original_content_range = upstream.headers.get("Content-Range")

        async def body_generator() -> AsyncIterator[bytes]:
            nonlocal upstream, direct_url
            await _increment_active_streams()
            logger.info("stream_start video_id=%s quality=%s", videoId, quality)
            max_retries = STREAM_MAX_RETRIES
            attempts = 0
            try:
                bytes_sent = 0
                while True:
                    try:
                        try:
                            async for chunk in upstream.content.iter_chunked(STREAM_CHUNK_SIZE):
                                bytes_sent += len(chunk)
                                yield chunk
                            break
                        except asyncio.CancelledError:
                            logger.info("client_disconnected video_id=%s quality=%s", videoId, quality)
                            raise
                        except Exception as exc:
                            if _retryable_stream_error(exc) and attempts < max_retries:
                                retry_started_at = time.monotonic()
                                logger.info(
                                    "upstream_disconnect video_id=%s quality=%s error=%s attempt=%s",
                                    videoId,
                                    quality,
                                    exc.__class__.__name__,
                                    attempts + 1,
                                )
                                with suppress(Exception):
                                    await upstream.release()
                                attempts += 1
                                retry_headers = dict(request_headers)
                                retry_range = _build_retry_range_header(original_range, bytes_sent)
                                if retry_range:
                                    retry_headers["Range"] = retry_range
                                else:
                                    retry_headers.pop("Range", None)
                                # প্রথমে একই cached URL-এ remaining byte range resume করি।
                                # সেটি open না হলে বা explicit invalid status দিলে fresh URL নিই।
                                if attempts == 1:
                                    try:
                                        retry_upstream = await _open_upstream(
                                            direct_url,
                                            retry_headers,
                                        )
                                    except UpstreamConnectError as retry_exc:
                                        logger.info(
                                            "cached_url_retry_failed video_id=%s quality=%s reason=%s",
                                            videoId,
                                            quality,
                                            retry_exc,
                                        )
                                        retry_upstream = None

                                    if (
                                        retry_upstream is not None
                                        and retry_upstream.status not in RETRYABLE_UPSTREAM_STATUSES
                                    ):
                                        upstream = retry_upstream
                                        logger.info(
                                            "cached_url_retry_started video_id=%s quality=%s",
                                            videoId,
                                            quality,
                                        )
                                    else:
                                        if retry_upstream is not None:
                                            await retry_upstream.release()
                                        _clear_cache_entry(_cache_key(videoId, quality))
                                        upstream, direct_url = await _build_upstream_response(
                                            videoId,
                                            quality,
                                            retry_headers,
                                        )
                                else:
                                    _clear_cache_entry(_cache_key(videoId, quality))
                                    upstream, direct_url = await _build_upstream_response(
                                        videoId,
                                        quality,
                                        retry_headers,
                                    )

                                if original_range or bytes_sent > 0:
                                    retry_status = upstream.status
                                    retry_content_range = upstream.headers.get("Content-Range")
                                    retry_content_type = upstream.headers.get("Content-Type")
                                    retry_accept_ranges = upstream.headers.get("Accept-Ranges")
                                    retry_range_start = _parse_content_range_start(retry_content_range)
                                    expected_offset = _expected_retry_offset(
                                        original_range,
                                        bytes_sent,
                                    )
                                    offset_valid = retry_range_start == expected_offset
                                    if (
                                        retry_status != 206
                                        or retry_content_range is None
                                        or retry_content_type != original_content_type
                                        or retry_accept_ranges != original_accept_ranges
                                        or not offset_valid
                                    ):
                                        logger.error(
                                            "retry_range_invalid video_id=%s quality=%s status=%s content_range=%s content_type=%s accept_ranges=%s original_content_type=%s original_accept_ranges=%s original_content_range=%s expected=206 expected_offset=%s actual_offset=%s",
                                            videoId,
                                            quality,
                                            retry_status,
                                            retry_content_range,
                                            retry_content_type,
                                            retry_accept_ranges,
                                            original_content_type,
                                            original_accept_ranges,
                                            original_content_range,
                                            expected_offset,
                                            retry_range_start,
                                        )
                                        with suppress(Exception):
                                            await upstream.release()
                                        # response headers/bytes ইতিমধ্যে ক্লায়েন্টকে পাঠানো হয়ে
                                        # গেছে, তাই এখন HTTPException রেইজ করলে Starlette
                                        # "response already started" RuntimeError দিয়ে crash করে।
                                        # তার বদলে generator gracefully থামিয়ে কানেকশন বন্ধ করে দিচ্ছি।
                                        logger.info(
                                            "stream_terminated_mid_retry video_id=%s quality=%s bytes_sent=%s",
                                            videoId,
                                            quality,
                                            bytes_sent,
                                        )
                                        return
                                    retry_latency_ms = int((time.monotonic() - retry_started_at) * 1000)
                                    logger.info(
                                        "upstream_retry_success video_id=%s attempt=%s bytes_sent=%s retry_latency_ms=%s",
                                        videoId,
                                        attempts,
                                        bytes_sent,
                                        retry_latency_ms,
                                    )
                                continue
                            logger.exception(
                                "stream_error video_id=%s quality=%s bytes_sent=%s attempt=%s",
                                videoId,
                                quality,
                                bytes_sent,
                                attempts,
                            )
                            raise
                    except asyncio.CancelledError:
                        logger.info("client_disconnected video_id=%s quality=%s", videoId, quality)
                        raise
                    except HTTPException:
                        raise
                    except Exception:
                        logger.exception(
                            "stream_error video_id=%s quality=%s bytes_sent=%s attempt=%s",
                            videoId,
                            quality,
                            bytes_sent,
                            attempts,
                        )
                        raise
            finally:
                with suppress(Exception):
                    if upstream is not None:
                        await upstream.release()
                await _decrement_active_streams()
                logger.info("stream_end video_id=%s quality=%s", videoId, quality)

        return StreamingResponse(
            body_generator(),
            status_code=status_code,
            headers=response_headers,
            media_type=response_headers.get("Content-Type"),
        )
    except HTTPException:
        raise
    except asyncio.CancelledError:
        logger.info("client_disconnected video_id=%s quality=%s", videoId, quality)
        raise
    except Exception as exc:
        logger.exception("stream_start_failure video_id=%s quality=%s", videoId, quality)
        raise HTTPException(status_code=500, detail="Failed to start stream") from exc
