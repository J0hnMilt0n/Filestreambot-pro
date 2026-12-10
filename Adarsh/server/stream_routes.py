
import asyncio
import logging
import html
import json
from pathlib import Path
import math
import mimetypes
import re
from urllib.parse import quote, unquote

from aiohttp import web
from aiohttp.client_exceptions import ClientConnectionError
from telethon.errors import AuthKeyUnregisteredError, FloodWaitError

from Adarsh.bot import multi_clients, work_loads
from Adarsh.vars import Var
from Adarsh.server.exceptions import FIleNotFound
from Adarsh.utils.custom_dl import ByteStreamer
from Adarsh.utils.youtube_dl import (
    YouTubeStreamer,
    get_youtube_streamer,
    load_aiohttp_cookie_jar,
)
from Adarsh.server.telegram_cooldown import (
    client_cooldown_remaining,
    client_is_cooling_down,
    mark_client_cooldown,
)


logger = logging.getLogger(__name__)

# Larger Telegram reads and HTTP windows reduce per-range DC setup overhead.
CHUNK_SIZE = 512 * 1024
MAX_RANGE_BYTES = 4 * 1024 * 1024

# Track application start time for uptime
import time
APP_START_TIME = time.time()

# One streamer instance per Telegram client.
streamers = {}
client_selection_cursor = 0
# Keep range requests for the same media on the client that already resolved
# its Telegram message metadata. This avoids repeated get_messages lookups
# when the browser issues multiple requests during startup and seeking.
file_client_affinity = {}


def get_streamer(index):
    client = multi_clients[index]
    # Disable Telethon's hidden short FloodWait sleeps so the application can
    # put this client into cooldown and route NEW streams to another bot.
    try:
        client.flood_sleep_threshold = 0
    except Exception:
        pass
    streamer = streamers.get(index)
    # A client can be replaced during failover/reconnect; never retain a
    # ByteStreamer bound to the previous disconnected client.
    if streamer is None or streamer.client is not client:
        if streamer is not None:
            try:
                asyncio.create_task(streamer.close())
            except RuntimeError:
                logger.exception("Unable to schedule retired streamer cleanup")
        streamer = ByteStreamer(client)
        streamers[index] = streamer
    return streamers[index]


def parse_range_header(range_header, file_size):
    """
    Parse a single HTTP byte range.

    Supports:
      bytes=0-1023
      bytes=1024-
      bytes=-1024
    """

    if not range_header:
        return 0, file_size - 1

    if not range_header.startswith("bytes="):
        raise ValueError("Invalid range unit")

    range_value = range_header.replace("bytes=", "", 1).strip()

    # Multiple ranges are not supported.
    if "," in range_value:
        raise ValueError("Multiple ranges are not supported")

    start_text, end_text = range_value.split("-", 1)

    if not start_text:
        # Suffix range: last N bytes.
        suffix_length = int(end_text)

        if suffix_length <= 0:
            raise ValueError("Invalid suffix range")

        start = max(file_size - suffix_length, 0)
        end = file_size - 1

    else:
        start = int(start_text)
        end = int(end_text) if end_text else file_size - 1

    if start < 0 or end < start or start >= file_size:
        raise ValueError("Requested range is not satisfiable")

    end = min(end, file_size - 1)

    return start, end


# YouTube URL patterns
YOUTUBE_PATTERNS = [
    r'(?:youtube\.com/watch\?v=|youtu\.be/|youtube\.com/embed/|youtube\.com/v/)([a-zA-Z0-9_-]{11})',
    r'^([a-zA-Z0-9_-]{11})$'  # Direct video ID
]

def is_youtube_url(text: str) -> bool:
    """Check if text is a YouTube URL or video ID."""
    for pattern in YOUTUBE_PATTERNS:
        if re.match(pattern, text):
            return True
    return False

def extract_youtube_id(text: str) -> str:
    """Extract YouTube video ID from URL or return ID if already an ID."""
    for pattern in YOUTUBE_PATTERNS:
        match = re.match(pattern, text)
        if match:
            return match.group(1)
    return text


def youtube_dual_track_fallback_response(video_id: str):
    """Tell the numeric player to switch to the browser-synchronized YouTube tracks."""
    logger.info(
        "Telegram media unavailable for file fallback; switching player to YouTube dual tracks %s",
        video_id
    )
    return web.Response(
        text="Telegram media is unavailable; switch to the YouTube audio/video tracks.",
        status=404,
        headers={
            "X-YouTube-Fallback": "dual-track",
            "Cache-Control": "no-store",
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
            "Access-Control-Allow-Headers": "Range, If-Range, Content-Type",
            "Access-Control-Expose-Headers": "X-YouTube-Fallback",
        }
    )


async def media_streamer(request):
    """
    Stream a Telegram file using Telethon with YouTube fallback.

    Expected route parameters:
        /watch/{message_id}/{file_name}
        /dl/{message_id}/{file_name}

    The message_id is the ID of the file in BIN_CHANNEL.
    Optional query params:
        ?id=youtube_id_or_url (used as fallback if Telegram file not found)
        ?start=seconds (custom start time for video playback)
    """

    try:
        raw_file_id = (
            request.match_info.get("id")
            or request.match_info.get("file_id")
        )

        # Optional YouTube fallback ID. Keep the requested /watch/{message_id}/{filename}
        # URL intact; only use this source if the Telegram file cannot be resolved.
        # Do not redirect this media route to the standalone /youtube player page.
        youtube_id_param = request.query.get("id")

        # Support custom start time via ?start=seconds query parameter
        start_seconds = request.query.get("start")
        start_bytes = 0
        if start_seconds:
            try:
                start_seconds = float(start_seconds)
                # We'll convert to bytes after getting file_size
                # For now, store the seconds value
            except ValueError:
                start_seconds = None
        
        if not raw_file_id:
            return web.Response(
                text="Missing file ID",
                status=400
            )

        # First, try Telegram file streaming
        try:
            file_id = int(raw_file_id)
        except (TypeError, ValueError):
            # If path ID is not an integer, check if it's a YouTube URL/ID
            if is_youtube_url(raw_file_id):
                youtube_id = extract_youtube_id(raw_file_id)
                # A normal browser navigation gets the synchronized dual-track
                # player; embedded media requests retain the legacy raw stream.
                if "text/html" in request.headers.get("Accept", ""):
                    return web.HTTPFound(f"/youtube/{youtube_id}")
                youtube_url = f"https://www.youtube.com/watch?v={youtube_id}"
                return await stream_youtube_video(request, youtube_url, youtube_id, start_seconds=start_seconds)
            return web.Response(
                text="Invalid file ID",
                status=400
            )

        if not multi_clients:
            if youtube_id_param and is_youtube_url(youtube_id_param):
                youtube_id = extract_youtube_id(youtube_id_param)
                youtube_url = f"https://www.youtube.com/watch?v={youtube_id}"
                return youtube_dual_track_fallback_response(youtube_id)
            return web.Response(
                text="Telegram clients are unavailable",
                status=503
            )

        # Filter out non-Telethon clients (like "pyro" Pyrogram client) for streaming
        telethon_clients = {k: v for k, v in multi_clients.items() if isinstance(k, int)}
        
        # Clean up disconnected clients from work_loads to prevent stale entries
        connected_clients = {k: v for k, v in telethon_clients.items() if v.is_connected()}
        cooling_clients = {
            k: client_cooldown_remaining(v) for k, v in connected_clients.items()
            if client_is_cooling_down(v)
        }
        available_clients = {
            k: v for k, v in connected_clients.items()
            if k not in cooling_clients
        }
        # Stop cache-maintenance tasks for clients that have been retired.
        for stale_index in set(streamers) - set(connected_clients):
            stale_streamer = streamers.pop(stale_index)
            await stale_streamer.close()

        if len(connected_clients) != len(telethon_clients):
            disconnected = set(telethon_clients.keys()) - set(connected_clients.keys())
            logger.warning("Removing disconnected clients from work_loads: %s", disconnected)
            for idx in disconnected:
                work_loads.pop(idx, None)
        
        if not available_clients:
            if youtube_id_param and is_youtube_url(youtube_id_param):
                return youtube_dual_track_fallback_response(
                    extract_youtube_id(youtube_id_param)
                )
            if cooling_clients:
                retry_after = min(cooling_clients.values())
                logger.warning(
                    "All connected Telegram clients are cooling down after FloodWait: %s",
                    cooling_clients
                )
                return web.Response(
                    text="Telegram is temporarily rate-limiting the streaming bots. Please retry shortly.",
                    status=503,
                    headers={"Retry-After": str(retry_after)}
                )
            logger.warning("No Telethon clients available for streaming")
            if youtube_id_param and is_youtube_url(youtube_id_param):
                return youtube_dual_track_fallback_response(
                    extract_youtube_id(youtube_id_param)
                )
            return web.Response(
                text="Telegram clients not ready, please retry in a moment",
                status=503,
                headers={"Retry-After": "30"}
            )

        # Least-loaded selection with round-robin tie breaking. Without the
        # tie breaker, equal-load requests always selected client 1, leaving
        # the other connected bots idle during bursts of browser range requests.
        global client_selection_cursor
        client_ids = sorted(available_clients.keys())
        rotation_start = client_selection_cursor % len(client_ids)
        client_selection_cursor += 1
        rotated_ids = client_ids[rotation_start:] + client_ids[:rotation_start]
        rotation_rank = {client_id: rank for rank, client_id in enumerate(rotated_ids)}
        candidates = sorted(
            client_ids,
            key=lambda client_index: (
                work_loads.get(client_index, 0),
                rotation_rank[client_index]
            )
        )
        # Prefer the client that already resolved this file. Browser video
        # startup and seeking issue multiple independent Range requests; using
        # one client keeps its ByteStreamer metadata cache hot and avoids
        # Telegram message lookups on every range.
        preferred_client = file_client_affinity.get(file_id)
        if preferred_client in available_clients:
            candidates = [preferred_client] + [
                candidate for candidate in candidates
                if candidate != preferred_client
            ]
        last_client_error = None
        streamer = None
        file_properties = None
        index = None

        for candidate_index in candidates:
            candidate_streamer = get_streamer(candidate_index)
            try:
                candidate_properties = await candidate_streamer.get_file_properties(file_id)
                if int(candidate_properties.file_size or 0) <= 0:
                    raise FIleNotFound
                index = candidate_index
                streamer = candidate_streamer
                file_properties = candidate_properties
                file_client_affinity[file_id] = candidate_index
                break
            except FloodWaitError as error:
                delay = mark_client_cooldown(
                    telethon_clients[candidate_index],
                    getattr(error, "seconds", 5)
                )
                last_client_error = error
                logger.warning(
                    "Telegram client %s hit FloodWait for %s seconds during metadata lookup; cooling it down",
                    candidate_index, delay
                )
                continue
            except AuthKeyUnregisteredError as error:
                last_client_error = error
                logger.error(
                    "Streaming client %s has an expired authorization; "
                    "removing it and using YouTube fallback when available",
                    candidate_index
                )
                multi_clients.pop(candidate_index, None)
                work_loads.pop(candidate_index, None)
                if file_client_affinity.get(file_id) == candidate_index:
                    file_client_affinity.pop(file_id, None)
                await candidate_streamer.client.disconnect()
                # An invalid Telegram authorization is not a reason to probe
                # every remaining bot for the same message.
                break
            except FIleNotFound as error:
                last_client_error = error
                logger.warning(
                    "Streaming client %s cannot find/access file %s; "
                    "skipping further bot lookups and using YouTube fallback when available",
                    candidate_index, file_id
                )
                # A missing message/media is not a rate limit. Other bots are
                # unlikely to improve this lookup, so avoid serial lookups.
                break
            except Exception as error:
                last_client_error = error
                logger.exception(
                    "Streaming client %s failed to retrieve file %s; "
                    "stopping bot rotation because the failure was not FloodWait",
                    candidate_index, file_id
                )
                break

        if file_properties is None:
            if youtube_id_param and is_youtube_url(youtube_id_param):
                return youtube_dual_track_fallback_response(
                    extract_youtube_id(youtube_id_param)
                )
            if isinstance(last_client_error, FIleNotFound):
                raise FIleNotFound
            if isinstance(last_client_error, FloodWaitError):
                retry_after = min(
                    (
                        client_cooldown_remaining(telethon_clients[candidate])
                        for candidate in candidates
                        if candidate in telethon_clients
                    ),
                    default=max(int(getattr(last_client_error, "seconds", 1)), 1)
                )
                logger.warning(
                    "All Telegram candidates were rate-limited for file %s; retry_after=%ss",
                    file_id, retry_after
                )
                return web.Response(
                    text="All Telegram streaming bots are temporarily rate-limited.",
                    status=503,
                    headers={"Retry-After": str(max(retry_after, 1))}
                )
            logger.error(
                "No connected Telegram bot could retrieve file %s; last error=%r",
                file_id, last_client_error
            )
            return web.Response(
                text="Telegram clients could not access this file. Please retry later.",
                status=503,
                headers={"Retry-After": "15"}
            )

        logger.info("Selected Telegram bot client %s for file %s", index, file_id)

        file_size = int(file_properties.file_size)

        if file_size <= 0:
            return web.Response(
                text="Invalid file size",
                status=404
            )

        file_name = (
            unquote(request.match_info.get("file_name", "")).replace("+", " ")
            or file_properties.file_name
            or f"file_{file_id}"
        )

        # Prefer Telegram's MIME type, but infer it from the filename when
        # Telegram stored the media as a generic document. This is important
        # for browser playback of formats such as WebM when nosniff is enabled.
        guessed_mime_type, _ = mimetypes.guess_type(file_name)
        mime_type = file_properties.mime_type or guessed_mime_type or "application/octet-stream"
        if mime_type == "application/octet-stream" and guessed_mime_type:
            mime_type = guessed_mime_type

        # Determine the requested byte range.
        # The LMS-origin service worker also supports a query fallback because
        # some cross-origin media fetch paths strip the Range request header.
        range_header = request.headers.get("Range") or request.query.get("_stream_range")
        
        # If no Range header but start_seconds provided, calculate byte position
        # Note: This is approximate since we don't know exact bitrate
        # For better seeking, the video player should send Range headers
        if not range_header and start_seconds is not None:
            # Estimate bytes from seconds (rough approximation: assume ~1MB/s for 720p)
            # This is a fallback; proper seeking requires Range header from player
            estimated_bitrate = 1_000_000  # ~8 Mbps
            start = int(start_seconds * estimated_bitrate)
            start = min(max(start, 0), file_size - 1)
            end = file_size - 1
            logger.info("Using start_seconds=%.1f, estimated start byte=%d", start_seconds, start)
        else:
            try:
                start, end = parse_range_header(
                    range_header,
                    file_size
                )
            except (ValueError, TypeError):
                return web.Response(
                    status=416,
                    headers={
                        "Content-Range": f"bytes */{file_size}",
                        "Accept-Ranges": "bytes"
                    }
                )

        # Bound each ranged response so an open-ended browser request does not
        # make the server download an entire large video before the player can
        # issue its next range. This is valid HTTP 206 behavior and also gives
        # the browser cache small, reusable byte-range records.
        if range_header and (end - start + 1) > MAX_RANGE_BYTES:
            end = min(start + MAX_RANGE_BYTES - 1, file_size - 1)

        content_length = end - start + 1

        # Calculate Telegram chunk boundaries.
        offset = (start // CHUNK_SIZE) * CHUNK_SIZE

        first_part_cut = start - offset

        last_part_cut = (end % CHUNK_SIZE) + 1

        part_count = (
            (end // CHUNK_SIZE)
            - (start // CHUNK_SIZE)
            + 1
        )

        is_partial = bool(range_header) or (start_seconds is not None and start > 0)
        status = 206 if is_partial else 200

        headers = {
            "Content-Type": mime_type,
            "Content-Length": str(content_length),
            "Accept-Ranges": "bytes",
            "Content-Disposition": (
                f'inline; filename="{quote(file_name)}"'
            ),
            "Cache-Control": "public, max-age=86400",
            "X-Content-Type-Options": "nosniff",
            # CORS headers for video element
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
            "Access-Control-Allow-Headers": "Range, Content-Type",
            "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
        }

        if status == 206:
            headers["Content-Range"] = (
                f"bytes {start}-{end}/{file_size}"
            )

        # Browsers and proxies may probe media URLs with HEAD before GET.
        # Return the same metadata without downloading the Telegram file.
        if request.method == "HEAD":
            logger.info(
                "Media HEAD file=%s size=%s mime=%s status=%s range=%s",
                file_id, file_size, mime_type, status, range_header
            )
            return web.Response(status=status, headers=headers)

        logger.info(
            "Media GET file=%s size=%s mime=%s status=%s range=%s bytes=%s "
            "fetch_dest=%s fetch_mode=%s user_agent=%s",
            file_id, file_size, mime_type, status, range_header, content_length,
            request.headers.get("Sec-Fetch-Dest", "-"),
            request.headers.get("Sec-Fetch-Mode", "-"),
            request.headers.get("User-Agent", "-")[:180]
        )

        response = web.StreamResponse(
            status=status,
            headers=headers
        )

        await response.prepare(request)

        # Ask ByteStreamer for the requested Telegram chunks.
        body = streamer.yield_file(
            file_id=file_properties,
            index=index,
            offset=offset,
            first_part_cut=first_part_cut,
            last_part_cut=last_part_cut,
            part_count=part_count,
            chunk_size=CHUNK_SIZE
        )

        bytes_sent = 0
        stream_complete = False
        stream_started_at = time.monotonic()
        first_byte_logged = False

        try:
            async for chunk in body:
                if not chunk:
                    continue

                # Do not send more bytes than the HTTP range requested.
                remaining = content_length - bytes_sent

                if remaining <= 0:
                    break

                if len(chunk) > remaining:
                    chunk = chunk[:remaining]

                await response.write(chunk)

                if not first_byte_logged:
                    first_byte_logged = True
                    logger.info(
                        "Media first byte file=%s range=%s elapsed_ms=%s",
                        file_id, range_header,
                        int((time.monotonic() - stream_started_at) * 1000)
                    )

                bytes_sent += len(chunk)

            if bytes_sent != content_length:
                logger.error(
                    "Incomplete stream for file %s: sent %s of %s bytes",
                    file_id,
                    bytes_sent,
                    content_length
                )
            else:
                stream_complete = True

        except (ConnectionResetError, asyncio.CancelledError, ClientConnectionError):
            logger.info(
                "Client disconnected while streaming file %s",
                file_id
            )
            return response

        except Exception as error:
            # Headers are already committed. Close the response instead of
            # appending an HTTP error body to media bytes.
            logger.exception("Telegram stream failed for file %s: %s", file_id, error)
            response.force_close()
            if request.transport and not request.transport.is_closing():
                request.transport.close()
            return response

        finally:
            await body.aclose()

        if not stream_complete:
            response.force_close()
            if request.transport and not request.transport.is_closing():
                request.transport.close()
            return response

        await response.write_eof()
        logger.info(
            "Media stream complete file=%s range=%s bytes=%s elapsed_ms=%s",
            file_id, range_header, bytes_sent,
            int((time.monotonic() - stream_started_at) * 1000)
        )
        return response

    except FIleNotFound:
        return web.Response(
            text="File not found",
            status=404
        )

    except asyncio.CancelledError:
        raise

    except Exception as e:
        logger.exception("File streaming failed: %s", e)

        if not request.transport or request.transport.is_closing():
            return web.Response(status=500)

        # Return actual error for debugging (remove in production)
        return web.Response(
            text=f"Internal streaming error: {type(e).__name__}: {e}",
            status=500
        )


async def youtube_track_stream(request):
    """Proxy one YouTube DASH track while preserving browser byte-range requests."""
    video_id = request.match_info.get("video_id", "")
    track = request.match_info.get("track", "")
    if not re.fullmatch(r"[A-Za-z0-9_-]{11}", video_id) or track not in ("video", "audio"):
        return web.Response(text="Invalid YouTube track request", status=400)

    youtube_url = f"https://www.youtube.com/watch?v={video_id}"
    yt_streamer = await get_youtube_streamer()
    upstream_headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36",
        "Referer": "https://www.youtube.com/",
        "Origin": "https://www.youtube.com",
        "Accept-Language": "en-US,en;q=0.9",
    }
    for header_name in ("Range", "If-Range"):
        if request.headers.get(header_name):
            upstream_headers[header_name] = request.headers[header_name]

    # Reuse the parsed cookie snapshot across browser byte-range requests;
    # each request receives its own in-memory jar, while yt-dlp extraction
    # continues to use private task-local files.
    cookie_jar = yt_streamer.get_aiohttp_cookie_jar()

    import aiohttp
    timeout = aiohttp.ClientTimeout(total=None, connect=30, sock_read=60)
    try:
        async with aiohttp.ClientSession(
            timeout=timeout,
            connector=aiohttp.TCPConnector(limit=20),
            cookie_jar=cookie_jar
        ) as session:
            for attempt in range(2):
                sources = await yt_streamer.get_separate_track_sources(
                    youtube_url, refresh=bool(attempt)
                )
                upstream_url = sources[f"{track}_url"]
                try:
                    async with session.request(
                        request.method,
                        upstream_url,
                        headers=upstream_headers,
                        # Keep the media request on the same egress IP that
                        # generated its signed URL during yt-dlp extraction.
                        proxy=sources.get("proxy_url"),
                        allow_redirects=True
                    ) as upstream:
                        if upstream.status in (403, 410) and attempt == 0:
                            logger.warning(
                                "YouTube %s track URL expired for %s; refreshing once",
                                track, video_id
                            )
                            continue

                        if upstream.status not in (200, 206, 416):
                            error_body = await upstream.content.read(1200)
                            logger.warning(
                                "YouTube %s track proxy failed for %s: HTTP %s %s",
                                track, video_id, upstream.status,
                                error_body.decode(errors="replace")[-500:]
                            )
                            return web.Response(
                                text=f"YouTube {track} track upstream returned HTTP {upstream.status}",
                                status=502
                            )

                        upstream_content_type = upstream.headers.get("Content-Type", "").split(";", 1)[0].lower()
                        if track == "video" and (
                            "mpegurl" in upstream_content_type
                            or "vnd.apple" in upstream_content_type
                            or upstream_content_type in ("application/x-mpegurl", "application/vnd.apple.mpegurl")
                        ):
                            logger.error(
                                "Refusing HLS manifest as video media for %s: content_type=%s "
                                "format_id=%s; selected URL is not a standalone video stream",
                                video_id, upstream_content_type, sources.get("video_format_id")
                            )
                            return web.Response(
                                text="YouTube returned an HLS manifest instead of a direct video stream",
                                status=502,
                                headers={"X-YouTube-Track-Error": "hls-manifest"}
                            )

                        response_headers = {
                            "Content-Type": upstream_content_type or sources[f"{track}_mime"],
                            "Accept-Ranges": upstream.headers.get("Accept-Ranges", "bytes"),
                            "Cache-Control": "private, max-age=30",
                            "Access-Control-Allow-Origin": "*",
                            "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
                            "Access-Control-Allow-Headers": "Range, If-Range, Content-Type",
                            "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
                            "X-Content-Type-Options": "nosniff",
                        }
                        for header_name in ("Content-Length", "Content-Range", "Last-Modified", "ETag"):
                            value = upstream.headers.get(header_name)
                            if value:
                                response_headers[header_name] = value

                        response = web.StreamResponse(
                            status=upstream.status,
                            headers=response_headers
                        )
                        await response.prepare(request)
                        if request.method != "HEAD" and upstream.status != 416:
                            async for chunk in upstream.content.iter_chunked(512 * 1024):
                                await response.write(chunk)
                        await response.write_eof()
                        return response
                except asyncio.CancelledError:
                    raise
                except (ConnectionResetError, ClientConnectionError):
                    # A downstream disconnect is expected when a media element
                    # replaces a Range request during seek/rebuffer. If the
                    # browser is still connected, treat this as an upstream
                    # YouTube connection failure and retry once.
                    if request.transport is None or request.transport.is_closing():
                        logger.info(
                            "YouTube %s track client disconnected for %s; stopping range transfer",
                            track, video_id
                        )
                        return web.Response(status=499)
                    if attempt:
                        raise
                    logger.warning(
                        "YouTube %s upstream connection reset for %s; retrying once",
                        track, video_id
                    )

                except Exception:
                    if attempt:
                        raise
                    logger.exception(
                        "YouTube %s track request failed for %s; refreshing URL once",
                        track, video_id
                    )

    except asyncio.CancelledError:
        logger.debug("YouTube %s track request cancelled for %s", track, video_id)
        raise
    except (ConnectionResetError, ClientConnectionError) as exc:
        if request.transport is None or request.transport.is_closing():
            logger.info(
                "YouTube %s track browser disconnected for %s; upstream request closed",
                track, video_id
            )
            return web.Response(status=499)
        logger.exception(
            "YouTube %s upstream connection failed for %s",
            track, video_id
        )
        return web.Response(
            text=f"YouTube upstream connection failed: {type(exc).__name__}",
            status=502
        )
    except Exception as exc:
        if request.transport is None or request.transport.is_closing():
            logger.info(
                "YouTube %s track request ended after client disconnect for %s",
                track, video_id
            )
            return web.Response(status=499)
        logger.exception("YouTube %s track proxy error for %s", track, video_id)
        return web.Response(
            text=f"YouTube track proxy failed: {type(exc).__name__}: {exc}",
            status=502
        )

    return web.Response(text="Unable to refresh YouTube track URL", status=502)


async def youtube_player_page(request):
    """Serve a synchronized two-track player for YouTube adaptive formats."""
    video_id = request.match_info.get("video_id", "")
    if not re.fullmatch(r"[A-Za-z0-9_-]{11}", video_id):
        return web.Response(text="Invalid YouTube video ID", status=400)

    title = html.escape(request.query.get("title") or f"YouTube video {video_id}")
    safe_video_id = json.dumps(video_id)
    page = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="referrer" content="no-referrer">
<title>{title}</title>
<style>
*{{box-sizing:border-box}}body{{margin:0;background:#10141d;color:#f5f7fb;font:16px system-ui,sans-serif}}
main{{max-width:1100px;margin:28px auto;padding:16px}}h1{{font-size:18px;font-weight:600;overflow-wrap:anywhere}}
video{{display:block;width:100%;max-height:78vh;background:#000;border-radius:10px}}
#status{{color:#aab4c5;font-size:13px;margin-top:10px;min-height:20px}}
</style>
</head>
<body><main>
<h1>{title}</h1>
<video id="video" controls playsinline preload="metadata"></video>
<audio id="audio" preload="metadata"></audio>
<div id="status">Resolving separate video and audio tracks…</div>
</main>
<script>
(() => {{
  const video = document.getElementById("video");
  const audio = document.getElementById("audio");
  const status = document.getElementById("status");
  const id = {safe_video_id};
  const base = "/youtube/" + encodeURIComponent(id) + "/";
  let syncTimer = null;
  let audioReady = false;

  const syncAudioPosition = () => {{
    if (!audioReady || !Number.isFinite(video.currentTime)) return;
    let target = video.currentTime;
    if (Number.isFinite(audio.duration) && audio.duration > 0) {{
      target = Math.min(target, Math.max(0, audio.duration - 0.05));
    }}
    if (Math.abs(audio.currentTime - target) > 0.2) {{
      try {{ audio.currentTime = target; }} catch (_) {{}}
    }}
  }};

  const syncPlayback = async () => {{
    if (video.paused || video.ended) {{
      audio.pause();
      return;
    }}
    if (!audioReady) return;
    audio.playbackRate = video.playbackRate;
    audio.volume = video.volume;
    audio.muted = video.muted;
    syncAudioPosition();
    try {{
      await audio.play();
      if (fallbackStarted) {{
        status.textContent = "YouTube audio/video tracks are playing and synchronized.";
      }}
    }} catch (error) {{
      // A seek or buffering event can temporarily interrupt the secondary audio
      // element. Never stop the primary video because audio failed to resume;
      // the sync timer will retry while video playback continues.
      status.textContent = "Resynchronizing audio after seek/buffering…";
      console.debug("YouTube audio resume deferred", error);
    }}
  }};

  video.addEventListener("play", syncPlayback);
  video.addEventListener("pause", () => audio.pause());
  video.addEventListener("seeking", () => {{
    if (!fallbackStarted) return;
    syncAudioPosition();
  }});
  video.addEventListener("seeked", () => {{
    if (!fallbackStarted) return;
    syncAudioPosition();
    // Preserve the user's play intent across a seek. The seeked event fires
    // after the browser has applied the new video position.
    if (!video.paused && !video.ended) syncPlayback();
  }});
  video.addEventListener("ratechange", () => {{
    audio.playbackRate = video.playbackRate;
  }});
  video.addEventListener("volumechange", () => {{
    audio.volume = video.volume;
    audio.muted = video.muted;
  }});
  video.addEventListener("waiting", () => audio.pause());
  video.addEventListener("playing", syncPlayback);
  video.addEventListener("ended", () => audio.pause());

  audio.addEventListener("loadedmetadata", () => {{
    audioReady = true;
    syncAudioPosition();
    status.textContent = "Separate tracks loaded. Playback and seeking are synchronized.";
    if (!video.paused) syncPlayback();
  }});
  audio.addEventListener("error", () => {{
    status.textContent = "Audio track failed to load. Refresh the page to resolve fresh YouTube URLs.";
    video.pause();
  }});
  video.addEventListener("error", () => {{
    status.textContent = "Video track failed to load. Refresh the page to retry.";
    audio.pause();
  }});

  syncTimer = window.setInterval(() => {{
    if (video.paused || video.ended || !audioReady) return;
    audio.playbackRate = video.playbackRate;
    if (Math.abs(audio.currentTime - video.currentTime) > 0.35) {{
      syncAudioPosition();
    }}
    if (audio.paused && !video.paused) syncPlayback();
  }}, 500);

  video.src = base + "video";
  audio.src = base + "audio";
  video.load();
  audio.load();
  window.addEventListener("pagehide", () => {{
    if (syncTimer !== null) window.clearInterval(syncTimer);
    audio.pause();
    video.pause();
  }});
}})();
</script>
</body></html>"""
    return web.Response(text=page, content_type="text/html")


async def stream_youtube_video(request, youtube_url: str, video_id: str, start_seconds: float = None):
    """Stream a YouTube video using yt-dlp with full Range request support.

    IMPORTANT: Response headers are sent IMMEDIATELY (before the slow yt-dlp
    extraction) so Koyeb's load balancer doesn't return 502 while we wait
    for Invidious/yt-dlp to resolve the stream URL.
    """
    try:
        yt_streamer = await get_youtube_streamer()

        # Parse Range header from request for seeking support
        range_header = request.headers.get("Range")
        start_bytes = 0
        end_bytes = None
        
        if range_header:
            # Parse "bytes=start-end" format
            try:
                range_str = range_header.replace("bytes=", "")
                if "-" in range_str:
                    start_str, end_str = range_str.split("-", 1)
                    if start_str:
                        start_bytes = int(start_str)
                    if end_str:                        end_bytes = int(end_str)
            except (ValueError, IndexError):
                logger.warning("Invalid Range header: %s", range_header)
        
        # Fallback to start_seconds query parameter if no Range header
        if start_bytes == 0 and start_seconds is not None:
            estimated_bitrate = 1_000_000  # ~8 Mbps
            start_bytes = int(start_seconds * estimated_bitrate)

        # Resolve once: either a single muxed upstream URL or a complete,
        # atomically cached FFmpeg output containing both audio and video.
        playback = await yt_streamer.get_playback_source(youtube_url)
        if playback.get("kind") == "file":
            path = playback["path"]
            filename = f'youtube_{video_id}{Path(path).suffix}'
            return web.FileResponse(
                path,
                headers={
                    "Content-Disposition": f'inline; filename="{filename}"',
                    "Cache-Control": "public, max-age=3600",
                    "Access-Control-Allow-Origin": "*",
                    "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
                    "Access-Control-Allow-Headers": "Range, Content-Type",
                    "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
                    "X-Content-Type-Options": "nosniff",
                },
            )
        stream_url = playback.get("url")
        if not stream_url:
            return web.Response(text="No stream URL found", status=500)

        content_length = None
        upstream_content_type = "video/mp4"

        # Prepare headers for upstream request
        import aiohttp
        headers_upstream = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Referer": "https://www.youtube.com/",
            "Accept-Language": "en-US,en;q=0.9",
            "Origin": "https://www.youtube.com",
        }
        cookie_path = yt_streamer._prepare_cookies()
        cookie_jar = load_aiohttp_cookie_jar(cookie_path)

        timeout = aiohttp.ClientTimeout(total=300, connect=30, sock_read=30)
        connector = aiohttp.TCPConnector(limit=10)
        
        # HEAD is intentionally un-ranged so Content-Length is the total size
        # of this exact selected media object.
        async with aiohttp.ClientSession(timeout=timeout, connector=connector, cookie_jar=cookie_jar) as session:
            async with session.head(stream_url, headers=headers_upstream) as resp:
                if resp.status in (403, 410):
                    # The signed URL expired between extraction and playback.
                    # Refresh metadata once before committing response headers.
                    logger.info("YouTube HEAD returned %s; refreshing extraction once", resp.status)
                    yt_streamer._info_cache.pop(video_id, None)
                    yt_streamer._stream_url_cache.pop(
                        f"{video_id}:best[acodec!=none][vcodec!=none]", None
                    )
                    playback = await yt_streamer.get_playback_source(youtube_url)
                    if playback.get("kind") == "file":
                        path = playback["path"]
                        return web.FileResponse(
                            path,
                            headers={
                                "Content-Disposition": f'inline; filename="youtube_{video_id}{Path(path).suffix}"',
                                "Cache-Control": "public, max-age=3600",
                                "Access-Control-Allow-Origin": "*",
                                "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
                            },
                        )
                    stream_url = playback.get("url")
                    if not stream_url:
                        return web.Response(text="Unable to refresh expired YouTube stream URL", status=502)
                    async with session.head(stream_url, headers=headers_upstream) as retry_resp:
                        if retry_resp.status not in (200, 206):
                            return web.Response(text=f"YouTube stream URL refresh failed: HTTP {retry_resp.status}", status=502)
                        cl = retry_resp.headers.get("Content-Length")
                        if cl:
                            content_length = int(cl)
                        upstream_content_type = retry_resp.headers.get("Content-Type", upstream_content_type).split(";", 1)[0]
                elif resp.status in (200, 206):
                    cl = resp.headers.get("Content-Length")
                    if cl:
                        content_length = int(cl)
                    upstream_content_type = resp.headers.get("Content-Type", upstream_content_type).split(";", 1)[0]
                    cr = resp.headers.get("Content-Range")
                    if cr and "/" in cr:
                        try:
                            content_length = int(cr.split("/")[-1])
                        except (ValueError, IndexError):
                            pass
                else:
                    logger.warning("YouTube upstream HEAD failed: HTTP %s", resp.status)

        # Now prepare response headers
        response_headers = {
            "Content-Type": upstream_content_type,
            "Accept-Ranges": "bytes",
            "Content-Disposition": f'inline; filename="youtube_{video_id}"',
            "Cache-Control": "public, max-age=3600",
            "X-Content-Type-Options": "nosniff",
            # CORS headers for video element
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
            "Access-Control-Allow-Headers": "Range, Content-Type",
            "Access-Control-Expose-Headers": "Content-Length, Content-Range, Accept-Ranges",
        }

        # Determine response status and Content-Range
        if range_header and content_length:
            # 206 Partial Content
            response_status = 206
            end_pos = end_bytes if end_bytes is not None else (content_length - 1)
            response_headers["Content-Range"] = f"bytes {start_bytes}-{end_pos}/{content_length}"
            response_headers["Content-Length"] = str(end_pos - start_bytes + 1)
        else:
            # 200 OK (full content or unknown size)
            response_status = 200
            if content_length:
                response_headers["Content-Length"] = str(content_length)

        response = web.StreamResponse(status=response_status, headers=response_headers)
        await response.prepare(request)

        # Now stream the actual content
        try:
            stream_gen = yt_streamer.stream_video(
                youtube_url,
                start=start_bytes,
                end=end_bytes,
                chunk_size=512 * 1024
            )

            bytes_sent = 0
            first_chunk = True
            while True:
                try:
                    timeout = 120.0 if first_chunk else 30.0
                    chunk = await asyncio.wait_for(stream_gen.__anext__(), timeout=timeout)
                    first_chunk = False
                except StopAsyncIteration:
                    break
                except asyncio.TimeoutError:
                    if first_chunk:
                        logger.warning("YouTube stream URL extraction timeout for %s (120s), closing", video_id)
                    else:
                        logger.warning("YouTube stream chunk read timeout for %s (30s), closing", video_id)
                    break

                if not chunk:
                    continue

                await response.write(chunk)
                bytes_sent += len(chunk)

            logger.info("YouTube stream complete for %s: %s bytes sent", video_id, bytes_sent)

        except (ConnectionResetError, asyncio.CancelledError):
            logger.info("Client disconnected while streaming YouTube video %s", video_id)
            raise

        except Exception as e:
            logger.exception("YouTube streaming failed for %s: %s", video_id, e)
            try:
                await response.write(
                    f"YouTube streaming error: {type(e).__name__}: {e}".encode()
                )
            except Exception:
                pass

        finally:
            await response.write_eof()

        return response

    except Exception as e:
        logger.exception("YouTube stream error: %s", e)
        if not request.transport or request.transport.is_closing():
            return web.Response(status=500)
        return web.Response(
            text=f"YouTube streaming error: {type(e).__name__}: {e}",
            status=500
        )


async def player_page(request):
    """Serve Telegram media first, then fall back to synchronized YouTube tracks."""
    file_name = unquote(request.match_info.get("file_name", "")).replace("+", " ")

    raw_id = request.match_info.get("id", "")
    try:
        file_id = int(raw_id)
    except (TypeError, ValueError):
        if re.fullmatch(r"[A-Za-z0-9_-]{11}", raw_id):
            return web.HTTPFound(f"/youtube/{raw_id}?title={quote(file_name)}")
        return web.Response(text="Invalid file ID", status=400)

    youtube_id_param = request.query.get("id")
    youtube_id = (
        extract_youtube_id(youtube_id_param)
        if youtube_id_param and is_youtube_url(youtube_id_param)
        else None
    )
    safe_youtube_id = json.dumps(youtube_id)
    safe_title = html.escape(file_name or f"Video {file_id}")
    media_url = f"/watch/{file_id}/{quote(file_name or f'file_{file_id}')}"
    if request.query_string:
        media_url += "?" + request.query_string
    # JSON encoding keeps query separators intact inside the JavaScript string.
    safe_media_url = json.dumps(media_url)

    page = f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="referrer" content="no-referrer">
<title>{safe_title}</title>
<style>
*{{box-sizing:border-box}}body{{margin:0;background:#10141d;color:#f5f7fb;font:16px system-ui,sans-serif}}
main{{max-width:1100px;margin:28px auto;padding:16px}}h1{{font-size:18px;font-weight:600;overflow-wrap:anywhere}}
video{{display:block;width:100%;max-height:78vh;background:#000;border-radius:10px}}
audio{{display:none}}
#status{{color:#aab4c5;font-size:13px;margin-top:10px;min-height:20px}}
</style>
</head>
<body><main>
<h1>{safe_title}</h1>
<video id="video" controls playsinline preload="none"></video>
<audio id="audio" preload="metadata"></audio>
<div id="status">Preparing Telegram playback and local range cache…</div>
</main>
<script>
(() => {{
  const video = document.getElementById("video");
  const audio = document.getElementById("audio");
  const status = document.getElementById("status");
  const source = {safe_media_url};
  const sourceUrl = new URL(source, location.href).href;
  const youtubeId = {safe_youtube_id};
  let fallbackStarted = false;
  let audioReady = false;
  let syncTimer = null;

  const syncAudioPosition = () => {{
    if (!audioReady || !Number.isFinite(video.currentTime)) return;
    let target = video.currentTime;
    if (Number.isFinite(audio.duration) && audio.duration > 0) {{
      target = Math.min(target, Math.max(0, audio.duration - 0.05));
    }}
    if (Math.abs(audio.currentTime - target) > 0.2) {{
      try {{ audio.currentTime = target; }} catch (_) {{}}
    }}
  }};

  const syncPlayback = async () => {{
    if (video.paused || video.ended) {{
      audio.pause();
      return;
    }}
    if (!audioReady || !fallbackStarted) return;
    audio.playbackRate = video.playbackRate;
    audio.volume = video.volume;
    audio.muted = video.muted;
    syncAudioPosition();
    try {{
      await audio.play();
    }} catch (error) {{
      // Audio is a secondary track. A rejected play() during a seek or
      // buffering must never stop the primary video track. The sync timer
      // and subsequent playing/seeked events will retry audio playback.
      status.textContent = "Video is continuing; resynchronizing audio…";
      console.debug("Audio resync deferred:", error);
    }}
  }};

  const startYoutubeFallback = () => {{
    if (!youtubeId || fallbackStarted) return;
    fallbackStarted = true;
    status.textContent = "Telegram file unavailable. Starting direct YouTube audio/video streams…";
    const base = "/youtube/" + encodeURIComponent(youtubeId) + "/";
    video.pause();
    audio.pause();
    video.src = base + "video";
    audio.src = base + "audio";
    video.load();
    audio.load();
  }};

  video.addEventListener("play", syncPlayback);
  video.addEventListener("pause", () => audio.pause());
  video.addEventListener("seeking", () => {{
    if (fallbackStarted) syncAudioPosition();
  }});
  video.addEventListener("seeked", () => {{
    if (!fallbackStarted) return;
    syncAudioPosition();
    // Resume the secondary track after the browser completes a seek,
    // without changing the user's video play/pause state.
    if (!video.paused && !video.ended) syncPlayback();
  }});
  video.addEventListener("ratechange", () => {{
    if (fallbackStarted) audio.playbackRate = video.playbackRate;
  }});
  video.addEventListener("volumechange", () => {{
    if (!fallbackStarted) return;
    audio.volume = video.volume;
    audio.muted = video.muted;
  }});
  video.addEventListener("waiting", () => audio.pause());
  video.addEventListener("playing", syncPlayback);
  video.addEventListener("ended", () => audio.pause());
  video.addEventListener("error", () => {{
    if (!fallbackStarted && youtubeId) {{
      startYoutubeFallback();
    }} else if (fallbackStarted) {{
      status.textContent = "YouTube video track failed. Refresh the page to resolve fresh stream URLs.";
      audio.pause();
    }} else {{
      status.textContent = "Telegram media could not be loaded.";
    }}
  }});

  audio.addEventListener("loadedmetadata", () => {{
    audioReady = true;
    syncAudioPosition();
    if (fallbackStarted) {{
      status.textContent = "Direct YouTube tracks loaded. Playback and seeking are synchronized.";
      if (!video.paused) syncPlayback();
    }}
  }});
  audio.addEventListener("error", () => {{
    if (fallbackStarted) {{
      // Do not couple an audio-track failure to the primary video controls.
      // The video remains usable; audio can be retried after its source recovers.
      status.textContent = "Video is continuing; the YouTube audio track needs to resynchronize.";
      console.warn("YouTube audio track error; keeping video playback active.");
    }}
  }});

  navigator.serviceWorker?.addEventListener("message", event => {{
    const data = event.data || {{}};
    if (data.url !== sourceUrl || fallbackStarted) return;
    const cachedMb = (data.cachedBytes / (1024 * 1024)).toFixed(1);
    const totalMb = (data.total / (1024 * 1024)).toFixed(1);
    if (data.type === "CACHE_PROGRESS") {{
      status.textContent = "Caching video on this device: " + cachedMb + " / " + totalMb + " MB (" + data.percent + "%)";
    }} else if (data.type === "CACHE_COMPLETE") {{
      status.textContent = "Complete video cached on this device: " + totalMb + " MB. Playback and seeking can now use local storage.";
    }} else if (data.type === "CACHE_PAUSED") {{
      status.textContent = "Cache paused at " + cachedMb + " / " + totalMb + " MB. Keep this page open; playback or another seek will resume caching.";
    }}
  }});

  syncTimer = window.setInterval(() => {{
    if (!fallbackStarted || video.paused || video.ended || !audioReady) return;
    audio.playbackRate = video.playbackRate;
    if (Math.abs(audio.currentTime - video.currentTime) > 0.35) {{
      syncAudioPosition();
    }}
    if (audio.paused && !video.paused) syncPlayback();
  }}, 500);

  if (navigator.storage?.persist) navigator.storage.persist().catch(() => {{}});
  const startTelegramPlayback = () => {{
    video.src = source;
    status.textContent = "Trying Telegram playback first…";
  }};
  if (!("serviceWorker" in navigator) || !("indexedDB" in window)) {{
    status.textContent = "Browser range caching is unavailable; trying Telegram playback directly.";
    startTelegramPlayback();
  }} else {{
    navigator.serviceWorker.register("/sw.js", {{scope:"/"}})
      .then(() => navigator.serviceWorker.ready)
      .then(() => {{
        if (navigator.serviceWorker.controller) startTelegramPlayback();
        else navigator.serviceWorker.addEventListener("controllerchange", startTelegramPlayback, {{once:true}});
      }})
      .catch(error => {{
        console.warn("Range cache registration failed", error);
        status.textContent = "Local range cache unavailable; trying Telegram playback directly.";
        startTelegramPlayback();
      }});
  }}

  window.addEventListener("pagehide", () => {{
    if (syncTimer !== null) window.clearInterval(syncTimer);
    audio.pause();
    video.pause();
  }});
}})();
</script>
</body></html>"""
    return web.Response(text=page, content_type="text/html")


async def stream_cache_service_worker(request):
    """Serve the root-scoped service worker used by the player page."""
    worker_path = Path(__file__).resolve().parent.parent / "template" / "stream-cache-sw.js"
    return web.FileResponse(
        worker_path,
        headers={
            "Content-Type": "application/javascript; charset=utf-8",
            "Service-Worker-Allowed": "/",
            "Cache-Control": "no-cache"
        }
    )


async def health_check(request):
    """Health check endpoint for container orchestration."""
    uptime_seconds = int(time.time() - APP_START_TIME)
    hours, remainder = divmod(uptime_seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    uptime_str = f"{hours}h {minutes}m {seconds}s"
    
    return web.json_response({
        "status": "healthy",
        "service": "filestreambot-pro",
        "clients_connected": sum(
            1 for client_id, client in multi_clients.items()
            if isinstance(client_id, int) and client.is_connected()
        ),
        "uptime": uptime_str,
        "uptime_seconds": uptime_seconds
    })


async def root_handler(request):
    """Root endpoint with basic info and uptime."""
    uptime_seconds = int(time.time() - APP_START_TIME)
    hours, remainder = divmod(uptime_seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    uptime_str = f"{hours}h {minutes}m {seconds}s"
    
    return web.json_response({
        "service": "filestreambot-pro",
        "status": "running",
        "uptime": uptime_str,
        "endpoints": {
            "health": "/health",
            "ready": "/ready",
            "stream": "/watch/{message_id}/{filename}",
            "download": "/dl/{message_id}/{filename}",
            "youtube_fallback": "?id=youtube_id_or_url",
            "youtube_player": "/youtube/{video_id}"
        }
    })


async def readiness_check(request):
    """Report ready only when at least one Telegram streaming client is connected."""
    connected_ids = [
        client_id for client_id, client in multi_clients.items()
        if isinstance(client_id, int) and client.is_connected()    ]
    if not connected_ids:
        return web.json_response({
            "status": "not_ready",
            "reason": "No Telethon streaming clients connected",
            "clients_connected": 0
        }, status=503)
    return web.json_response({
        "status": "ready",
        "service": "filestreambot-pro",
        "clients_connected": len(connected_ids),
        "client_ids": sorted(connected_ids)
    })


async def options_handler(request):
    """Handle CORS preflight requests."""
    return web.Response(
        status=200,
        headers={
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
            "Access-Control-Allow-Headers": "Range, Content-Type",
            "Access-Control-Max-Age": "86400",
        }
    )



async def youtube_browser_proxy_probe(request):
    """Diagnostic page: test whether this browser can CORS-fetch YouTube media endpoints.

    This deliberately does not create a proxy or forward arbitrary URLs through
    Koyeb. It tests the browser's own cross-origin access, which is a prerequisite
    for any browser-assisted yt-dlp request relay.
    """
    page = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>YouTube browser relay probe</title>
<style>
body{font:16px system-ui,sans-serif;max-width:760px;margin:32px auto;padding:0 16px;background:#101827;color:#edf2f7}
h1{font-size:1.5rem}p{line-height:1.5;color:#cbd5e1}
button{padding:10px 16px;border:0;border-radius:8px;background:#f97316;color:#111827;font-weight:700}
input{box-sizing:border-box;width:100%;padding:12px;border-radius:8px;border:1px solid #475569;background:#0f172a;color:#fff;margin:8px 0 12px}
pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#0b1220;border:1px solid #334155;border-radius:8px;padding:12px;min-height:100px}
.small{font-size:.9rem;color:#94a3b8}
</style>
</head>
<body>
<h1>YouTube browser-relay feasibility test</h1>
<p>This page tests whether this browser can read YouTube responses using cross-origin fetch. It does not proxy traffic or send your entered URL to Koyeb.</p>
<button id="run">Test YouTube CORS access</button>
<h2>Optional: test a signed googlevideo media URL</h2>
<p class="small">Paste a temporary media URL obtained from your own yt-dlp test. It stays in this page and is fetched directly by your browser. Do not share the URL; it may contain temporary access tokens.</p>
<input id="mediaUrl" type="url" placeholder="https://...googlevideo.com/...">
<button id="testMedia">Test one-byte media range</button>
<pre id="output">Ready. Run the YouTube CORS test first.</pre>
<script>
(() => {
  const output = document.getElementById("output");
  const log = (value) => { output.textContent += "\n" + value; };
  document.getElementById("run").addEventListener("click", async () => {
    output.textContent = "Testing browser fetch to YouTube…";
    for (const url of [
      "https://www.youtube.com/robots.txt",
      "https://www.youtube.com/iframe_api"
    ]) {
      try {
        const response = await fetch(url, {
          method: "GET", mode: "cors", credentials: "omit",
          cache: "no-store"
        });
        log(url + " → readable response; HTTP " + response.status);
        log("Access-Control-Allow-Origin: " +
          (response.headers.get("access-control-allow-origin") || "(not exposed)"));
        await response.body?.cancel();
      } catch (error) {
        log(url + " → BLOCKED: " + (error?.message || String(error)));
      }
    }
    log("A blocked fetch means this browser cannot act as a generic HTTP relay for that endpoint.");
  });
  document.getElementById("testMedia").addEventListener("click", async () => {
    const raw = document.getElementById("mediaUrl").value.trim();
    let parsed;
    try { parsed = new URL(raw); } catch (_) {
      output.textContent = "Enter a valid HTTPS media URL."; return;
    }
    if (parsed.protocol !== "https:" ||
        !(parsed.hostname === "googlevideo.com" || parsed.hostname.endsWith(".googlevideo.com"))) {
      output.textContent = "Only HTTPS googlevideo.com media URLs are accepted."; return;
    }
    output.textContent = "Testing one-byte range directly from this browser…";
    try {
      const response = await fetch(parsed.href, {
        method: "GET", mode: "cors", credentials: "omit",
        cache: "no-store", headers: { "Range": "bytes=0-0" }
      });
      log("Readable response; HTTP " + response.status);
      log("Content-Range: " + (response.headers.get("content-range") || "(not exposed)"));
      log("Accept-Ranges: " + (response.headers.get("accept-ranges") || "(not exposed)"));
      await response.body?.cancel();
    } catch (error) {
      log("BLOCKED: " + (error?.message || String(error)));
      log("The browser cannot read this media response through fetch; a WebSocket relay cannot bypass this CORS restriction.");
    }
  });
})();
</script>
</body>
</html>"""
    return web.Response(
        text=page,
        content_type="text/html",
        headers={"Cache-Control": "no-store", "X-Robots-Tag": "noindex"}
    )


routes = [
    web.get("/", root_handler),
    web.get("/health", health_check),
    web.get("/sw.js", stream_cache_service_worker),
    web.get("/player/{id}/{file_name}", player_page),
    web.get("/youtube/{video_id}", youtube_player_page),
    web.get("/youtube-browser-proxy-test", youtube_browser_proxy_probe),
    web.get("/youtube/{video_id}/{track}", youtube_track_stream),
    web.get("/ready", readiness_check),
    web.get("/watch/{id}/{file_name}", media_streamer),
    web.get("/dl/{id}/{file_name}", media_streamer),
    # Handle double-slash URLs (e.g., //watch/...)
    web.get("//watch/{id}/{file_name}", media_streamer),
    web.get("//dl/{id}/{file_name}", media_streamer),
    web.options("/watch/{id}/{file_name}", options_handler),
    web.options("/dl/{id}/{file_name}", options_handler),
    web.options("//watch/{id}/{file_name}", options_handler),
    web.options("//dl/{id}/{file_name}", options_handler),
]