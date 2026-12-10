"""Dynamic, MongoDB-backed pool of HTTPS-capable public HTTP proxies.

Public proxies are untrusted and unreliable. Only HTTPS CONNECT-capable HTTP
proxies are admitted, every candidate is checked against YouTube itself, and
runtime yt-dlp outcomes continuously update the score/cooldown.
"""
import asyncio
import hashlib
import logging
import os
import time
from datetime import datetime, timedelta, timezone
from typing import Optional

import aiohttp
import motor.motor_asyncio

logger = logging.getLogger(__name__)

DEFAULT_SOURCE = (
    "https://cdn.jsdelivr.net/gh/ProxyScrape/free-proxy-list@main/"
    "proxies/protocols/https/data.json"
)
DEFAULT_TEST_VIDEO_URL = "https://www.youtube.com/watch?v=BaW_jenozKc"


class YouTubeProxyPool:
    def __init__(self, mongo_uri: str, database_name: str):
        self._client = motor.motor_asyncio.AsyncIOMotorClient(
            mongo_uri, serverSelectionTimeoutMS=5000, tz_aware=True
        )
        self._collection = self._client[database_name].youtube_proxies
        self._task: Optional[asyncio.Task] = None
        self._scan_lock = asyncio.Lock()
        self._closed = False
        self._refresh_seconds = max(300, int(os.getenv("YOUTUBE_PROXY_REFRESH_SECONDS", "1800")))
        self._max_candidates = max(10, min(500, int(os.getenv("YOUTUBE_PROXY_SCAN_LIMIT", "150"))))
        self._concurrency = max(1, min(50, int(os.getenv("YOUTUBE_PROXY_SCAN_CONCURRENCY", "20"))))
        self._source_url = os.getenv("YOUTUBE_PROXY_SOURCE_URL", DEFAULT_SOURCE).strip()
        self._test_video_url = os.getenv("YOUTUBE_PROXY_TEST_VIDEO_URL", DEFAULT_TEST_VIDEO_URL).strip()
        self._yt_dlp_path = os.getenv("YT_DLP_PATH", "yt-dlp").strip() or "yt-dlp"

    async def start(self):
        """Create indexes and launch the independent refresh loop."""
        await self._collection.create_index("proxy_id", unique=True)
        await self._collection.create_index([("status", 1), ("score", -1), ("last_checked", -1)])
        self._task = asyncio.create_task(self._refresh_loop(), name="youtube-proxy-pool")
        logger.info("YouTube proxy pool background worker started")

    async def close(self):
        self._closed = True
        if self._task and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        self._client.close()

    async def _refresh_loop(self):
        # Refresh immediately at startup, then on a fixed independent cadence.
        while not self._closed:
            try:
                await self.refresh()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("YouTube proxy pool refresh failed; existing records remain available")
            try:
                await asyncio.sleep(self._refresh_seconds)
            except asyncio.CancelledError:
                raise

    @staticmethod
    def _proxy_id(proxy_url: str) -> str:
        return hashlib.sha256(proxy_url.encode("utf-8")).hexdigest()

    async def _fetch_candidates(self):
        timeout = aiohttp.ClientTimeout(total=20, connect=8)
        headers = {"User-Agent": "Filestreambot-YouTubeProxyPool/1.0"}
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            async with session.get(self._source_url) as response:
                response.raise_for_status()
                payload = await response.json(content_type=None)

        if not isinstance(payload, list):
            raise ValueError("Proxy source returned an unexpected JSON shape")

        candidates = []
        seen = set()
        for item in payload:
            if not isinstance(item, dict):
                continue
            protocol = str(item.get("protocol") or "").lower()
            ip = str(item.get("ip") or "").strip()
            try:
                port = int(item.get("port"))
            except (TypeError, ValueError):
                continue
            # aiohttp's HTTP proxy support is used for both extraction and
            # media-range requests. Require an HTTPS-capable CONNECT proxy.
            if protocol != "http" or item.get("ssl") is not True:
                continue
            if not ip or not (1 <= port <= 65535):
                continue
            proxy_url = f"http://{ip}:{port}"
            if proxy_url in seen:
                continue
            seen.add(proxy_url)
            candidates.append({
                "proxy_id": self._proxy_id(proxy_url),
                "proxy_url": proxy_url,
                "protocol": protocol,
                "country": item.get("country"),
                "country_code": item.get("country_code"),
                "anonymity": item.get("anonymity"),
                "source_uptime_percent": item.get("uptime_percent"),
                "source_latency_ms": item.get("latency_ms"),
                "source_last_checked": item.get("last_checked"),
            })
        return candidates[: self._max_candidates]

    async def _check_proxy(self, candidate, semaphore):
        """Validate a candidate with a real, lightweight yt-dlp extraction."""
        proxy_url = candidate["proxy_url"]
        async with semaphore:
            started = time.monotonic()
            process = None
            try:
                env = os.environ.copy()
                deno_path = "/root/.deno/bin"
                if deno_path not in env.get("PATH", ""):
                    env["PATH"] = deno_path + ":" + env.get("PATH", "")
                for path in ("/usr/local/bin", "/usr/bin", "/opt/deno"):
                    if path not in env.get("PATH", ""):
                        env["PATH"] = path + ":" + env.get("PATH", "")

                command = [
                    self._yt_dlp_path,
                    "--ignore-config",
                    "--no-warnings",
                    "--no-playlist",
                    "--simulate",
                    "--dump-single-json",
                    "--socket-timeout", "12",
                    "--retries", "0",
                    "--extractor-retries", "0",
                    "--remote-components", "ejs:github",
                    "--age-limit", "99",
                    "--referer", "https://www.youtube.com/",
                    "--proxy", proxy_url,
                    self._test_video_url,
                ]
                process = await asyncio.create_subprocess_exec(
                    *command,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    env=env,
                )
                stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=30)
                if process.returncode != 0:
                    detail = stderr.decode("utf-8", errors="replace")[-500:]
                    detail = self._redact_proxy_text(detail)
                    raise RuntimeError(detail or f"yt-dlp exited with code {process.returncode}")

                import json
                metadata = json.loads(stdout.decode("utf-8", errors="replace"))
                if not isinstance(metadata, dict) or not metadata.get("id") or not metadata.get("formats"):
                    raise RuntimeError("yt-dlp returned incomplete video metadata")

                latency_ms = int((time.monotonic() - started) * 1000)
                return candidate, True, latency_ms, None
            except asyncio.CancelledError:
                if process and process.returncode is None:
                    process.kill()
                    await process.wait()
                raise
            except asyncio.TimeoutError:
                if process and process.returncode is None:
                    process.kill()
                    await process.wait()
                return candidate, False, int((time.monotonic() - started) * 1000), "yt-dlp probe timed out"
            except Exception as exc:
                return candidate, False, int((time.monotonic() - started) * 1000), str(exc)[:300]

    @staticmethod
    def _redact_proxy_text(value: str) -> str:
        import re
        return re.sub(r"(?i)(https?|socks5h?)://[^/@\s]+@", r"\1://***@", value)

    async def refresh(self):
        async with self._scan_lock:
            candidates = await self._fetch_candidates()
            if not candidates:
                logger.warning("Proxy source returned no HTTPS-capable HTTP proxies")
                return

            now = datetime.now(timezone.utc)
            # Refresh new entries and entries not checked in the previous 20 min.
            stale_before = now - timedelta(minutes=20)
            semaphore = asyncio.Semaphore(self._concurrency)
            known_cursor = self._collection.find(
                {"proxy_id": {"$in": [item["proxy_id"] for item in candidates]}},
                {"proxy_id": 1, "last_checked": 1, "status": 1},
            )
            known = {
                item["proxy_id"]: item
                async for item in known_cursor
            }
            checks = []
            for candidate in candidates:
                existing = known.get(candidate["proxy_id"])
                if (existing and existing.get("status") == "yt_dlp_ok"
                        and existing.get("last_checked") and existing["last_checked"] > stale_before):
                    await self._collection.update_one(
                        {"proxy_id": candidate["proxy_id"]},
                        {"$set": {"last_seen": now, "source_metadata": {
                            key: value for key, value in candidate.items()
                            if key not in ("proxy_id", "proxy_url")
                        }}},
                    )
                    continue
                checks.append(self._check_proxy(candidate, semaphore))

            results = await asyncio.gather(*checks, return_exceptions=True)
            checked = healthy = 0
            for result in results:
                if isinstance(result, Exception):
                    continue
                candidate, ok, latency_ms, error_name = result
                checked += 1
                if ok:
                    healthy += 1
                now = datetime.now(timezone.utc)
                score = max(0, 1000 - latency_ms - (0 if ok else 1000))
                update = {
                    "proxy_url": candidate["proxy_url"],
                    "last_seen": now,
                    "last_checked": now,
                    "latency_ms": latency_ms,
                    "country": candidate.get("country"),
                    "country_code": candidate.get("country_code"),
                    "status": "yt_dlp_ok" if ok else "dead",
                    "score": score,
                    "source": "proxyscrape",
                    "source_metadata": {
                        key: value for key, value in candidate.items()
                        if key not in ("proxy_id", "proxy_url")
                    },
                }
                if ok:
                    update["last_network_success"] = now
                    update["last_error"] = None
                    await self._collection.update_one(
                        {"proxy_id": candidate["proxy_id"]},
                        {
                            "$set": update,
                            "$setOnInsert": {"success_count": 0, "failure_count": 0, "runtime_failures": 0},
                        },
                        upsert=True,
                    )
                else:
                    update["last_error"] = error_name
                    await self._collection.update_one(
                        {"proxy_id": candidate["proxy_id"]},
                        {
                            "$set": update,
                            "$setOnInsert": {"success_count": 0, "failure_count": 0, "runtime_failures": 0},
                        },
                        upsert=True,
                    )
            logger.info(
                "YouTube proxy pool yt-dlp validation complete: source=%s checked=%s extraction_ok=%s",
                len(candidates), checked, healthy,
            )

    async def get_candidates(self, limit=8):
        """Return fresh proxies ranked by extraction latency, then runtime reliability."""
        now = datetime.now(timezone.utc)
        fresh_after = now - timedelta(minutes=25)
        pipeline = [
            {"$match": {
                "status": "yt_dlp_ok",
                "last_checked": {"$gte": fresh_after},
                "$or": [
                    {"cooldown_until": {"$exists": False}},
                    {"cooldown_until": {"$lte": now}},
                ],
            }},
            {"$addFields": {
                "_runtime_attempts": {
                    "$add": [
                        {"$ifNull": ["$success_count", 0]},
                        {"$ifNull": ["$failure_count", 0]},
                    ]
                }
            }},
            {"$addFields": {
                "runtime_success_rate": {
                    "$cond": [
                        {"$gt": ["$_runtime_attempts", 0]},
                        {"$divide": [
                            {"$ifNull": ["$success_count", 0]},
                            "$_runtime_attempts",
                        ]},
                        None,
                    ]
                }
            }},
            {"$sort": {"latency_ms": 1, "runtime_success_rate": -1, "score": -1}},
            {"$limit": max(1, min(100, int(limit)))},
            {"$project": {"_runtime_attempts": 0}},
        ]
        return await self._collection.aggregate(pipeline).to_list(length=max(1, min(100, int(limit))))

    async def get_performance_report(self, limit=25):
        """Return a readable ranking based on measured yt-dlp latency and runtime outcomes."""
        cursor = self._collection.find(
            {},
            {
                "_id": 0,
                "proxy_url": 1,
                "country": 1,
                "country_code": 1,
                "status": 1,
                "latency_ms": 1,
                "score": 1,
                "success_count": 1,
                "failure_count": 1,
                "runtime_failures": 1,
                "last_checked": 1,
                "last_ytdlp_success": 1,
                "last_network_success": 1,
                "last_success": 1,
                "cooldown_until": 1,
                "last_error": 1,
            },
        ).sort([("latency_ms", 1)]).limit(max(1, min(500, int(limit))))

        records = await cursor.to_list(length=max(1, min(500, int(limit))))
        for record in records:
            successes = int(record.get("success_count") or 0)
            failures = int(record.get("failure_count") or 0)
            attempts = successes + failures
            record["runtime_attempts"] = attempts
            record["runtime_success_rate"] = (
                round(successes / attempts * 100, 1) if attempts else None
            )
        # Healthy candidates first, then fastest measured extraction, then runtime reliability.
        records.sort(key=lambda item: (
            item.get("status") != "yt_dlp_ok",
            item.get("latency_ms") is None,
            item.get("latency_ms") if item.get("latency_ms") is not None else float("inf"),
            -(item.get("runtime_success_rate") if item.get("runtime_success_rate") is not None else -1),
        ))
        return records

    async def record_result(self, proxy_url: str, success: bool, error: Optional[str] = None):
        if not proxy_url:
            return
        proxy_id = self._proxy_id(proxy_url)
        now = datetime.now(timezone.utc)
        if success:
            await self._collection.update_one(
                {"proxy_id": proxy_id},
                {
                    "$inc": {"success_count": 1},
                    "$set": {"last_success": now, "last_runtime_result": "success"},
                    "$unset": {"cooldown_until": "", "last_error": ""},
                },
            )
            return

        # Runtime yt-dlp rejection is stronger evidence than a basic TCP check.
        await self._collection.update_one(
            {"proxy_id": proxy_id},
            {
                "$inc": {"failure_count": 1, "runtime_failures": 1},
                "$set": {
                    "last_runtime_failure": now,
                    "last_runtime_result": "failure",
                    "last_error": (error or "yt-dlp failed")[:300],
                    "status": "runtime_failed",
                    "cooldown_until": now + timedelta(minutes=30),
                },
                "$max": {"score": 0},
            },
        )


_proxy_pool: Optional[YouTubeProxyPool] = None


async def start_youtube_proxy_pool(mongo_uri: Optional[str], database_name: str):
    global _proxy_pool
    if not mongo_uri:
        logger.warning("DATABASE_URL is not configured; dynamic YouTube proxy pool is disabled")
        return None
    if _proxy_pool is None:
        _proxy_pool = YouTubeProxyPool(mongo_uri, database_name)
        try:
            await _proxy_pool.start()
        except Exception:
            _proxy_pool._client.close()
            _proxy_pool = None
            raise
    return _proxy_pool


def get_youtube_proxy_pool() -> Optional[YouTubeProxyPool]:
    return _proxy_pool


async def stop_youtube_proxy_pool():
    global _proxy_pool
    pool, _proxy_pool = _proxy_pool, None
    if pool:
        await pool.close()
