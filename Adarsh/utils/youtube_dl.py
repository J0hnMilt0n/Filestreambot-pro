# (c) adarsh-goel

import asyncio
import base64
import hashlib
import logging
import os
import shlex
from typing import Optional, AsyncGenerator, Dict, Any

import aiohttp

logger = logging.getLogger(__name__)


def copy_aiohttp_cookie_jar(source_jar):
    """Create a fresh aiohttp jar without sharing mutable request cookie state."""
    if source_jar is None:
        return None

    from http.cookies import SimpleCookie
    from yarl import URL

    target_jar = aiohttp.CookieJar()
    for cookie in source_jar:
        morsels = SimpleCookie()
        morsels[cookie.key] = cookie.value
        morsel = morsels[cookie.key]
        domain = cookie["domain"]
        path = cookie["path"]
        if domain:
            morsel["domain"] = domain
        if path:
            morsel["path"] = path
        if cookie["secure"]:
            morsel["secure"] = True
        if cookie["expires"]:
            morsel["expires"] = cookie["expires"]
        if cookie["httponly"]:
            morsel["httponly"] = True

        host = (domain or "www.youtube.com").lstrip(".")
        scheme = "https" if cookie["secure"] else "http"
        target_jar.update_cookies(
            morsels,
            response_url=URL(f"{scheme}://{host}{path or '/'}"),
        )

    return target_jar


def load_aiohttp_cookie_jar(cookie_path):
    """Convert a Netscape/Mozilla cookie file into aiohttp's native jar."""
    if not cookie_path:
        return None

    import http.cookiejar
    from email.utils import formatdate
    from http.cookies import SimpleCookie
    from yarl import URL

    source_jar = http.cookiejar.MozillaCookieJar(cookie_path)
    source_jar.load(ignore_discard=True, ignore_expires=True)

    aiohttp_jar = aiohttp.CookieJar()
    for cookie in source_jar:
        morsels = SimpleCookie()
        morsels[cookie.name] = cookie.value
        morsel = morsels[cookie.name]

        if cookie.domain_specified and cookie.domain:
            morsel["domain"] = cookie.domain
        if cookie.path_specified and cookie.path:
            morsel["path"] = cookie.path
        if cookie.secure:
            morsel["secure"] = True
        if cookie.expires is not None:
            morsel["expires"] = formatdate(cookie.expires, usegmt=True)
        if cookie.has_nonstandard_attr("HttpOnly"):
            morsel["httponly"] = True

        host = (cookie.domain or "www.youtube.com").lstrip(".")
        scheme = "https" if cookie.secure else "http"
        response_url = URL(f"{scheme}://{host}{cookie.path or '/'}")
        aiohttp_jar.update_cookies(morsels, response_url=response_url)

    return aiohttp_jar




class YouTubeStreamer:
    """Stream YouTube videos using yt-dlp with Invidious fallback."""

    def __init__(self):
        self.yt_dlp_path = "yt-dlp"
        self.disabled = os.getenv("DISABLE_YT_DLP", "false").strip().lower() in {
            "1", "true", "yes", "on"
        }
        if self.disabled:
            logger.warning(
                "YouTube yt-dlp streaming is disabled by DISABLE_YT_DLP; "
                "Telegram media streaming remains enabled"
            )
        self._ffmpeg_checked = False
        self._has_ffmpeg = False
        self._deno_checked = False
        self._has_deno = False
        # Cookie file for YouTube authentication (optional)
        # Default to /app/youtube_cookies.txt for Koyeb deployment
        self.cookie_file = os.getenv("YOUTUBE_COOKIES_FILE", "/app/youtube_cookies.txt")
        # Cookie content from env var (alternative to file)
        self.cookie_content = os.getenv("YOUTUBE_COOKIES")
        # Isolated cookie snapshots keyed by asyncio task so concurrent
        # yt-dlp requests cannot share or delete one another's cookie file.
        self._cookie_temp_files: Dict[Any, str] = {}
        # Cache the parsed aiohttp jar across byte-range requests. yt-dlp still
        # receives a private per-task snapshot because it may rewrite its input.
        self._aiohttp_cookie_jar_cache = None
        self._aiohttp_cookie_jar_fingerprint = None
        # Cookie invalidation state (persists across method calls)
        self._cookies_invalidated = False
        # Cache for video info to avoid duplicate calls
        self._info_cache: Dict[str, Dict[str, Any]] = {}
        self._info_cache_expiry: Dict[str, float] = {}
        # Cache for stream URLs to avoid re-extraction on seeks
        self._stream_url_cache: Dict[str, str] = {}
        # Short-lived signed URLs for independently proxied DASH tracks.
        self._track_source_cache: Dict[str, Dict[str, Any]] = {}
        self._track_source_expiry: Dict[str, float] = {}
        self._track_source_locks: Dict[str, asyncio.Lock] = {}
        # Configured Webshare proxy cooldowns. Proxy URLs stay in environment
        # variables and are never written to application logs.
        self._youtube_proxy_cooldowns: Dict[str, float] = {}
        # The proxy used by the current async task to resolve signed media URLs.
        self._task_proxy_urls: Dict[Any, Optional[str]] = {}
        # Track Invidious failures to skip if consistently failing
        self._invidious_failures = 0
        self._invidious_skip_threshold = 3  # Skip Invidious after 3 consecutive failures

    def _ensure_enabled(self):
        """Fail fast when YouTube extraction/streaming is disabled by deployment config."""
        if self.disabled:
            raise RuntimeError(
                "YouTube streaming is disabled by DISABLE_YT_DLP; "
                "use the YouTube iframe player instead"
            )

    def _prepare_cookies(self) -> Optional[str]:
        if os.getenv("DENY_COOKIES") == "true":
            return
        """Create a private cookie snapshot for the current async request.

        yt-dlp can rewrite its cookie input after extraction. Per-task snapshots
        keep the configured source immutable and prevent concurrent requests from
        deleting or modifying each other's cookie files.
        """
        task = asyncio.current_task()
        if task is None:
            logger.warning("Cookie preparation called outside an asyncio task")
            return None

        cached_path = self._cookie_temp_files.get(task)
        if cached_path and os.path.exists(cached_path):
            return cached_path

        logger.info(
            "_prepare_cookies called: _cookies_invalidated=%s, cookie_content_set=%s, cookie_file=%s",
            self._cookies_invalidated, bool(self.cookie_content), self.cookie_file
        )
        if self._cookies_invalidated:
            logger.info("Cookies invalidated, skipping cookie preparation")
            return None

        import tempfile

        def write_snapshot(content: str, source: str) -> str:
            handle = tempfile.NamedTemporaryFile(
                mode="w", suffix=".txt", delete=False, prefix="yt_cookies_snapshot_"
            )
            try:
                handle.write(content)
                handle.close()
            except Exception:
                handle.close()
                try:
                    os.unlink(handle.name)
                except OSError:
                    pass
                raise
            self._cookie_temp_files[task] = handle.name
            logger.info("Prepared private YouTube cookie snapshot from %s", source)
            return handle.name

        if self.cookie_content:
            return write_snapshot(self.cookie_content, "YOUTUBE_COOKIES env var")

        b64_cookies = os.getenv("YOUTUBE_COOKIES_B64")
        if b64_cookies:
            try:
                decoded = base64.b64decode(b64_cookies).decode("utf-8")
                return write_snapshot(decoded, "YOUTUBE_COOKIES_B64 env var")
            except Exception as exc:
                logger.warning("Failed to decode YOUTUBE_COOKIES_B64: %s", exc)

        if self.cookie_file and os.path.exists(self.cookie_file):
            import http.cookiejar
            try:
                with open(self.cookie_file, "r", encoding="utf-8") as cookie_source:
                    content = cookie_source.read()
                if not content.strip():
                    logger.warning("Cookie file %s is empty, ignoring", self.cookie_file)
                    return None

                test_jar = http.cookiejar.MozillaCookieJar()
                test_jar.load(self.cookie_file, ignore_discard=True, ignore_expires=True)
                if len(test_jar) == 0:
                    logger.warning(
                        "Cookie file %s has no valid cookies; ignoring it", self.cookie_file
                    )
                    return None

                snapshot = write_snapshot(content, self.cookie_file)
                logger.info("Loaded %d cookies into private snapshot", len(test_jar))
                return snapshot
            except (OSError, http.cookiejar.LoadError, UnicodeError) as exc:
                logger.warning("Cookie file %s could not be read or parsed: %s", self.cookie_file, exc)
                return None

        logger.info("No valid cookie source found, proceeding without cookies")
        return None

    def get_aiohttp_cookie_jar(self):
        """Return an isolated aiohttp cookie jar without snapshotting per Range request.

        The source fingerprint invalidates the in-memory parsed jar if the cookie
        environment or configured cookie file changes. yt-dlp continues to use
        private task-local snapshots through _prepare_cookies().
        """
        file_state = None
        if self.cookie_file:
            try:
                stat = os.stat(self.cookie_file)
                file_state = (stat.st_mtime_ns, stat.st_size)
            except OSError:
                pass

        env_cookies = (self.cookie_content or "") + "\\0" + (os.getenv("YOUTUBE_COOKIES_B64") or "")
        fingerprint = (
            hashlib.sha256(env_cookies.encode("utf-8")).hexdigest(),
            self.cookie_file,
            file_state,
            self._cookies_invalidated,
        )
        if fingerprint == self._aiohttp_cookie_jar_fingerprint:
            return copy_aiohttp_cookie_jar(self._aiohttp_cookie_jar_cache)

        cookie_path = self._prepare_cookies()
        try:
            jar = load_aiohttp_cookie_jar(cookie_path)
        finally:
            self._cleanup_cookies()

        self._aiohttp_cookie_jar_cache = jar
        self._aiohttp_cookie_jar_fingerprint = fingerprint
        return copy_aiohttp_cookie_jar(jar)

    def _cleanup_cookies(self):
        """Remove only the current async request's private cookie snapshot."""
        task = asyncio.current_task()
        if task is None:
            return
        cookie_path = self._cookie_temp_files.pop(task, None)
        if cookie_path:
            try:
                os.unlink(cookie_path)
            except FileNotFoundError:
                pass
            except OSError as exc:
                logger.debug("Could not remove temporary YouTube cookie snapshot: %s", exc)

    def _get_base_cmd(self):
        """Base yt-dlp command with anti-bot options and SABR support."""
        # Ensure Deno is in PATH for n challenge solving (YouTube SABR experiment)
        import os
        env = os.environ.copy()
        deno_path = "/root/.deno/bin"
        if deno_path not in env.get("PATH", ""):
            env["PATH"] = deno_path + ":" + env.get("PATH", "")
        # Also add common Deno locations
        for p in ["/usr/local/bin", "/usr/bin", "/opt/deno"]:
            if p not in env.get("PATH", ""):
                env["PATH"] = p + ":" + env.get("PATH", "")
        
        cmd = [
            self.yt_dlp_path,
            # Keep TLS certificate verification enabled: public proxy candidates must not be able to MITM YouTube cookies.
            "--no-warnings",
            "--ignore-errors",
            "--extractor-retries", "3",
            "--socket-timeout", "30",
            # Keep yt-dlp's EJS challenge solver components current. This matches
            # the successful local test using the GitHub-hosted solver release.
            "--remote-components", "ejs:github",
            # Let the installed yt-dlp release select its current supported
            # YouTube player clients. Hard-coding old clients breaks as YouTube
            # retires or changes player APIs.
            # Age-gate bypass
            "--age-limit", "99",
            # NOTE: Removed --extractor-args youtube:skip=hls,dash
            # HLS/DASH are often the ONLY available formats. Skipping them causes
            # "Requested format is not available" for many videos.
            "--referer", "https://www.youtube.com/",
        ]
        
        # Add cookies from env var or file
        cookie_path = self._prepare_cookies()
        if cookie_path:
            cmd.extend(["--cookies", cookie_path])
        
        return cmd, env

    async def _get_youtube_proxy_candidates(self):
        """Return fresh MongoDB-validated proxies first, then configured fallbacks."""
        from urllib.parse import urlsplit

        configured = []
        try:
            from Adarsh.utils.youtube_proxy_pool import get_youtube_proxy_pool
            pool = get_youtube_proxy_pool()
            if pool:
                for item in await pool.get_candidates(limit=8):
                    proxy_url = item.get("proxy_url")
                    if proxy_url:
                        configured.append((f"mongodb:{item.get('proxy_id', '')[:10]}", proxy_url))
        except Exception:
            logger.warning("Unable to read dynamic YouTube proxy pool; using configured fallbacks", exc_info=True)

        # Keep the old environment variables as a migration fallback only.
        for env_name in ("YOUTUBE_PROXY_1", "YOUTUBE_PROXY_2"):
            proxy_url = os.getenv(env_name, "").strip()
            if not proxy_url:
                continue
            try:
                parsed = urlsplit(proxy_url)
                valid = (
                    parsed.scheme.lower() in ("http", "https", "socks4", "socks5", "socks5h")
                    and bool(parsed.hostname)
                    and parsed.port is not None
                )
            except ValueError:
                valid = False

            if not valid:
                logger.warning("%s is not a valid proxy URL; skipping it", env_name)
                continue
            configured.append((env_name, proxy_url))

        if not configured:
            return []

        now = asyncio.get_running_loop().time()
        available = [
            item for item in configured
            if self._youtube_proxy_cooldowns.get(item[0], 0) <= now
        ]
        # If all local fallbacks are cooling down, still allow the dynamic
        # pool's database cooldown filter to supply candidates on the next call.
        return available or configured

    @staticmethod
    def _redact_proxy_credentials(value: str) -> str:
        """Avoid leaking proxy usernames/passwords in yt-dlp error messages."""
        import re
        return re.sub(
            r"(?i)(https?|socks5h?)://[^/@\s]+@",
            lambda match: match.group(1) + "://***@",
            value
        )

    async def _run_ytdlp(self, command, env, timeout: int = 60):
        """Run yt-dlp through the configured proxy pool with one-by-one failover."""
        self._ensure_enabled()
        proxies = await self._get_youtube_proxy_candidates()
        attempts = proxies if proxies else [(None, None)]
        failures = []

        for index, (env_name, proxy_url) in enumerate(attempts, start=1):
            attempt_command = list(command)
            if proxy_url:
                # yt-dlp options must precede the trailing video URL.
                insert_at = max(1, len(attempt_command) - 1)
                attempt_command[insert_at:insert_at] = ["--proxy", proxy_url]

            proc = None
            try:
                proc = await asyncio.create_subprocess_exec(
                    *attempt_command,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    env=env
                )
                stdout, stderr = await asyncio.wait_for(
                    proc.communicate(), timeout=timeout
                )
                return_code = proc.returncode
            except asyncio.TimeoutError:
                if proc and proc.returncode is None:
                    proc.kill()
                    await proc.communicate()
                error_text = "yt-dlp request timed out"
                return_code = -1
                stdout = b""
                stderr = error_text.encode()
            except Exception as exc:
                error_text = str(exc)
                return_code = -1
                stdout = b""
                stderr = error_text.encode(errors="replace")

            if return_code == 0 and stdout.strip():
                task = asyncio.current_task()
                if task is not None:
                    # Signed googlevideo URLs can be tied to the egress IP that
                    # generated them. Keep this route attached to this task so
                    # get_video_info can pass it along with the extracted URLs.
                    self._task_proxy_urls[task] = proxy_url
                if env_name:
                    self._youtube_proxy_cooldowns.pop(env_name, None)
                    if env_name.startswith("mongodb:"):
                        try:
                            from Adarsh.utils.youtube_proxy_pool import get_youtube_proxy_pool
                            pool = get_youtube_proxy_pool()
                            if pool:
                                await pool.record_result(proxy_url, True)
                        except Exception:
                            logger.debug("Could not persist proxy success result", exc_info=True)
                    logger.info("YouTube extraction succeeded via %s", env_name)
                return stdout, stderr, return_code

            detail = stderr.decode(errors="replace")[-1200:] or "yt-dlp returned no output"
            detail = self._redact_proxy_credentials(detail)
            failures.append(f"{env_name or 'direct connection'}: {detail}")

            if env_name:
                self._youtube_proxy_cooldowns[env_name] = (
                    asyncio.get_running_loop().time() + 300
                )
                if env_name.startswith("mongodb:"):
                    try:
                        from Adarsh.utils.youtube_proxy_pool import get_youtube_proxy_pool
                        pool = get_youtube_proxy_pool()
                        if pool:
                            await pool.record_result(proxy_url, False, detail)
                    except Exception:
                        logger.debug("Could not persist proxy failure result", exc_info=True)
            if index < len(attempts):
                logger.warning(
                    "YouTube extraction attempt %s/%s failed; trying the next configured route",
                    index, len(attempts)
                )

        raise RuntimeError(
            "yt-dlp failed on all configured YouTube routes: " + " | ".join(failures)
        )

    async def _check_ffmpeg(self) -> bool:
        """Check if ffmpeg is available."""
        if self._ffmpeg_checked:
            return self._has_ffmpeg
        
        try:
            proc = await asyncio.create_subprocess_exec(
                "ffmpeg", "-version",
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
            await proc.communicate()
            self._has_ffmpeg = proc.returncode == 0
        except Exception:
            self._has_ffmpeg = False
        
        self._ffmpeg_checked = True
        logger.info("ffmpeg available: %s", self._has_ffmpeg)
        return self._has_ffmpeg

    async def _check_deno(self) -> bool:
        """Check if Deno is available for n-challenge solving (SABR experiment)."""
        if hasattr(self, '_deno_checked') and self._deno_checked:
            return getattr(self, '_has_deno', False)
        
        # Check multiple possible Deno locations (Docker installs to /root/.deno/bin)
        deno_paths = [
            "deno",  # In PATH
            "/root/.deno/bin/deno",  # Docker default
            "/usr/local/bin/deno",
            "/usr/bin/deno",
            "/opt/deno/deno",
        ]
        
        for deno_path in deno_paths:
            try:
                proc = await asyncio.create_subprocess_exec(
                    deno_path, "--version",
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE
                )
                stdout, _ = await proc.communicate()
                if proc.returncode == 0:
                    self._has_deno = True
                    logger.info("Deno available at %s: %s", deno_path, stdout.decode().strip().split('\n')[0])
                    self._deno_checked = True
                    return True
            except FileNotFoundError:
                # Executable not found at this path, try next
                continue
            except Exception as e:
                logger.debug("Deno check error at %s: %s", deno_path, e)
                continue
        
        self._has_deno = False
        logger.warning("Deno not found in any standard location - YouTube JavaScript challenge solving may be unavailable")
        self._deno_checked = True
        return False

    def _extract_video_id(self, url: str) -> str:
        """Extract video ID from YouTube URL."""
        if "v=" in url:
            return url.split("v=")[-1].split("&")[0]
        elif "youtu.be/" in url:
            return url.split("youtu.be/")[-1].split("?")[0]
        return url

    async def _get_invidious_info(self, video_id: str) -> Optional[Dict[str, Any]]:
        """Get video info from Invidious instances (fast, no yt-dlp)."""
        # Skip Invidious if consistently failing
        if self._invidious_failures >= self._invidious_skip_threshold:
            logger.warning("Skipping Invidious (failed %d times consecutively)", self._invidious_failures)
            return None
        
        # More reliable Invidious instances (some may be blocked on Koyeb)
        # Prioritize instances known to work better
        # Added more instances for better reliability on Koyeb
        invidious_instances = [
            # Add maintained public instances here only when actively configured.
        ]
        if not invidious_instances:
            logger.debug("Invidious is disabled; skipping metadata fallback")
            return None

        for instance in invidious_instances:
            try:
                invidious_url = f"{instance}/api/v1/videos/{video_id}"
                async with aiohttp.ClientSession() as session:
                    async with session.get(invidious_url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                        if resp.status == 200:
                            content_type = resp.headers.get("Content-Type", "")
                            if "application/json" not in content_type:
                                logger.warning("Invidious %s returned non-JSON: %s", instance, content_type)
                                continue
                            import json
                            data = await resp.json()
                            # Convert Invidious format to yt-dlp-like format
                            info = {
                                "id": video_id,
                                "title": data.get("title", "YouTube Video"),
                                "duration": data.get("length_seconds", 0),
                                "formats": [],
                            }
                            # Add format info from Invidious
                            for fmt in data.get("adaptiveFormats", []):
                                info["formats"].append({
                                    "url": fmt.get("url"),
                                    "ext": fmt.get("mimeType", "").split("/")[-1].split(";")[0],
                                    "filesize": fmt.get("contentLength"),
                                    "format_id": fmt.get("itag"),
                                    "height": fmt.get("height"),
                                    "width": fmt.get("width"),
                                    "fps": fmt.get("fps"),
                                    "vcodec": fmt.get("mimeType", "").split("/")[0] if "video" in fmt.get("mimeType", "") else "none",
                                    "acodec": fmt.get("mimeType", "").split("/")[0] if "audio" in fmt.get("mimeType", "") else "none",
                                })
                            logger.info("Got video info from Invidious: %s", instance)
                            # Reset failure count on success
                            self._invidious_failures = 0
                            return info
            except Exception as e:
                logger.warning("Invidious %s failed: %s", instance, e)
                continue
        
        # All instances failed
        self._invidious_failures += 1
        logger.warning("All Invidious instances failed (total failures: %d)", self._invidious_failures)
        return None

    async def _get_invidious_stream_url(self, video_id: str) -> Optional[str]:
        """Get direct stream URL from Invidious (fast, no yt-dlp)."""
        # Skip Invidious if consistently failing
        if self._invidious_failures >= self._invidious_skip_threshold:
            logger.warning("Skipping Invidious stream (failed %d times consecutively)", self._invidious_failures)
            return None
        
        invidious_instances = [
            # Add maintained public instances here only when actively configured.
        ]
        if not invidious_instances:
            logger.debug("Invidious is disabled; skipping stream fallback")
            return None

        for instance in invidious_instances:
            try:
                invidious_url = f"{instance}/api/v1/videos/{video_id}"
                async with aiohttp.ClientSession() as session:
                    async with session.get(invidious_url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
                        if resp.status == 200:
                            import json
                            data = await resp.json()
                            # Find best mp4 format
                            best_url = None
                            for fmt in data.get("adaptiveFormats", []):
                                if fmt.get("mimeType", "").startswith("video/") and fmt.get("url"):
                                    best_url = fmt["url"]
                                    break
                            if not best_url:
                                for fmt in data.get("adaptiveFormats", []):
                                    if fmt.get("url"):
                                        best_url = fmt["url"]
                                        break
                            if best_url:
                                logger.info("Got stream URL from Invidious: %s", instance)
                                # Reset failure count on success
                                self._invidious_failures = 0
                                return best_url
            except Exception as e:
                logger.warning("Invidious stream %s failed: %s", instance, e)
                continue
        
        # All instances failed
        self._invidious_failures += 1
        logger.warning("All Invidious stream instances failed (total failures: %d)", self._invidious_failures)
        return None

    async def get_video_info(self, url: str) -> dict:
        """Extract and cache yt-dlp metadata, with at most one cookie fallback."""
        self._ensure_enabled()
        import json
        video_id = self._extract_video_id(url)
        cached = self._info_cache.get(video_id)
        if cached and self._info_cache_expiry.get(video_id, 0) > asyncio.get_running_loop().time():
            return cached
        if cached:
            self._info_cache.pop(video_id, None)
            self._info_cache_expiry.pop(video_id, None)

        has_deno = await self._check_deno()
        cmd, env = self._get_base_cmd()
        cmd.extend(["--dump-single-json", "--no-warnings", "--no-playlist", "--skip-download", url])

        async def run(command):
            out, err, return_code = await self._run_ytdlp(command, env, timeout=60)
            if return_code != 0 or not out.strip():
                raise RuntimeError(err.decode(errors="replace")[-1200:] or "yt-dlp returned no metadata")
            info = json.loads(out.decode())
            task = asyncio.current_task()
            if task is not None:
                info["_proxy_url"] = self._task_proxy_urls.pop(task, None)
            return info

        try:
            try:
                info = await run(cmd)
            except Exception as first_error:
                # Retry only when the first invocation actually used cookies.
                # Do not repeat an identical extraction after a no-cookie failure.
                clean_cmd = list(cmd)
                try:
                    cookie_index = clean_cmd.index("--cookies")
                except ValueError:
                    logger.error("yt-dlp metadata extraction failed without cookies: %s", first_error)
                    info = {"id": video_id, "title": "YouTube Video", "formats": []}
                else:
                    error_text = str(first_error).lower()
                    bot_verification = any(marker in error_text for marker in (
                        "sign in to confirm you're not a bot",
                        "confirm you're not a bot",
                        "not a bot",
                    ))
                    if bot_verification:
                        # Removing cookies cannot solve a bot-verification
                        # challenge and only creates another request. Preserve
                        # the original error so operators know to refresh the
                        # exported YouTube cookies or review the deployment IP.
                        logger.error(
                            "YouTube rejected cookie-authenticated metadata for %s "
                            "with bot verification; skipping the ineffective no-cookie retry: %s",
                            video_id, first_error
                        )
                        info = {"id": video_id, "title": "YouTube Video", "formats": []}
                    else:
                        logger.warning(
                            "yt-dlp metadata extraction failed; retrying once without cookies: %s",
                            first_error
                        )
                        del clean_cmd[cookie_index:cookie_index + 2]
                        try:
                            info = await run(clean_cmd)
                        except Exception:
                            logger.exception("yt-dlp metadata extraction failed on the single no-cookie retry")
                            info = {"id": video_id, "title": "YouTube Video", "formats": []}
            self._info_cache[video_id] = info
            # YouTube media URLs are signed and can expire; keep format metadata short-lived.
            cache_seconds = 240 if info.get("formats") else 30
            self._info_cache_expiry[video_id] = asyncio.get_running_loop().time() + cache_seconds
            logger.info("yt-dlp metadata ready for %s (Deno available: %s)", video_id, has_deno)
            return info
        finally:
            task = asyncio.current_task()
            if task is not None:
                self._task_proxy_urls.pop(task, None)
            self._cleanup_cookies()

    async def get_stream_url(self, url: str, quality: str = "best[acodec!=none][vcodec!=none]") -> Optional[str]:
        """Return one muxed A/V URL; separate tracks are handled by get_playback_source."""
        self._ensure_enabled()
        video_id = self._extract_video_id(url)
        cache_key = f"{video_id}:{quality}"
        cached = self._stream_url_cache.get(cache_key)
        if cached:
            return cached

        info = await self.get_video_info(url)
        formats = [
            f for f in info.get("formats", [])
            if f.get("url") and f.get("vcodec") not in (None, "none")
            and f.get("acodec") not in (None, "none")
        ]
        if formats:
            formats.sort(key=lambda f: (
                f.get("height") or 0, f.get("tbr") or 0,
                f.get("filesize") or f.get("filesize_approx") or 0
            ), reverse=True)
            selected = formats[0]
            self._stream_url_cache[cache_key] = selected["url"]
            return selected["url"]

        # Metadata may omit signed URLs. Ask yt-dlp once for the muxed selector.
        cmd, env = self._get_base_cmd()
        cmd.extend(["-g", "-f", quality, url])
        try:
            out, err, return_code = await self._run_ytdlp(cmd, env, timeout=45)
            urls = [line.strip() for line in out.decode().splitlines() if line.strip()]
            if return_code == 0 and len(urls) == 1:
                self._stream_url_cache[cache_key] = urls[0]
                return urls[0]
            if len(urls) > 1:
                logger.info("yt-dlp selected separate tracks; FFmpeg muxing will be used")
            else:
                logger.warning("No muxed stream URL for %s: %s", video_id, err.decode(errors="replace")[-500:])
        except Exception as exc:
            logger.warning("Muxed URL extraction failed for %s: %s", video_id, exc)
        finally:
            self._cleanup_cookies()
        return None

    async def get_separate_track_sources(self, url: str, refresh: bool = False) -> dict:
        """Resolve browser-compatible video-only and audio-only URLs for synchronized playback."""
        self._ensure_enabled()
        video_id = self._extract_video_id(url)
        loop = asyncio.get_running_loop()
        if refresh:
            self._track_source_cache.pop(video_id, None)
            self._track_source_expiry.pop(video_id, None)
            self._info_cache.pop(video_id, None)
            self._info_cache_expiry.pop(video_id, None)

        cached = self._track_source_cache.get(video_id)
        if cached and self._track_source_expiry.get(video_id, 0) > loop.time():
            return cached

        lock = self._track_source_locks.setdefault(video_id, asyncio.Lock())
        async with lock:
            cached = self._track_source_cache.get(video_id)
            if cached and self._track_source_expiry.get(video_id, 0) > loop.time():
                return cached

            info = await self.get_video_info(url)
            formats = info.get("formats", [])

            # Only select standalone HTTP(S) media resources. HLS/DASH manifests and
            # fragment-based protocols are not single files the browser can parse
            # through this byte-range proxy.
            def is_direct_media(item):
                media_url = (item.get("url") or "").lower()
                protocol = (item.get("protocol") or "").lower()
                path = media_url.split("?", 1)[0]
                return (
                    bool(media_url)
                    and protocol in ("http", "https")
                    and not path.endswith((".m3u8", ".m3u", ".mpd"))
                    and "mpegurl" not in (item.get("format_note") or "").lower()
                )

            # Prefer H.264 + AAC in standalone MP4/M4A resources.
            video_formats = [
                item for item in formats
                if is_direct_media(item)
                and item.get("vcodec") not in (None, "none")
                and item.get("acodec") in (None, "none")
                and (item.get("vcodec") or "").lower().startswith(("avc1", "h264"))
                and item.get("ext") == "mp4"
            ]
            audio_formats = [
                item for item in formats
                if is_direct_media(item)
                and item.get("acodec") not in (None, "none")
                and item.get("vcodec") in (None, "none")
                and item.get("ext") in ("m4a", "mp4")
                and any(codec in (item.get("acodec") or "").lower() for codec in ("mp4a", "aac"))
            ]

            # Fall back to a matched WebM pair, still requiring direct HTTP(S) URLs.
            if not video_formats or not audio_formats:
                video_formats = [
                    item for item in formats
                    if is_direct_media(item)
                    and item.get("vcodec") not in (None, "none")
                    and item.get("acodec") in (None, "none")
                    and any(codec in (item.get("vcodec") or "").lower() for codec in ("vp9", "vp09", "vp8"))
                    and item.get("ext") == "webm"
                ]
                audio_formats = [
                    item for item in formats
                    if is_direct_media(item)
                    and item.get("acodec") not in (None, "none")
                    and item.get("vcodec") in (None, "none")
                    and item.get("ext") == "webm"
                    and any(codec in (item.get("acodec") or "").lower() for codec in ("opus", "vorbis"))
                ]

            if not video_formats or not audio_formats:
                raise RuntimeError("YouTube did not provide a browser-compatible separate audio/video pair")

            video_formats.sort(
                key=lambda item: (item.get("height") or 0, item.get("tbr") or 0),
                reverse=True
            )
            audio_formats.sort(
                key=lambda item: (item.get("abr") or 0, item.get("tbr") or 0),
                reverse=True
            )
            video_fmt, audio_fmt = video_formats[0], audio_formats[0]
            video_url, audio_url = video_fmt.get("url"), audio_fmt.get("url")

            if not video_url or not audio_url:
                selector = f"{video_fmt.get('format_id')}+{audio_fmt.get('format_id')}"
                command, env = self._get_base_cmd()
                command.extend(["-g", "-f", selector, url])
                try:
                    stdout, stderr, return_code = await self._run_ytdlp(
                        command, env, timeout=45
                    )
                    resolved = [line.strip() for line in stdout.decode(errors="replace").splitlines() if line.strip()]
                    if return_code != 0 or len(resolved) != 2:
                        raise RuntimeError(
                            stderr.decode(errors="replace")[-1200:]
                            or "yt-dlp did not return both DASH track URLs"
                        )
                    video_url, audio_url = resolved
                finally:
                    self._cleanup_cookies()

            result = {
                "video_url": video_url,
                "audio_url": audio_url,
                # Use the same egress proxy for media requests as extraction;
                # YouTube signed URLs may be rejected from a different IP.
                "proxy_url": info.get("_proxy_url"),
                "title": info.get("title") or "YouTube Video",
                "duration": info.get("duration"),
                "video_mime": "video/mp4" if video_fmt.get("ext") == "mp4" else "video/webm",
                "audio_mime": "audio/mp4" if audio_fmt.get("ext") in ("m4a", "mp4") else "audio/webm",
                "video_format_id": video_fmt.get("format_id"),
                "audio_format_id": audio_fmt.get("format_id"),
            }
            self._track_source_cache[video_id] = result
            self._track_source_expiry[video_id] = loop.time() + 240
            logger.info(
                "Resolved direct separate playback tracks for %s: "
                "video=%s protocol=%s ext=%s codec=%s mime=%s height=%s; "
                "audio=%s protocol=%s ext=%s codec=%s mime=%s bitrate=%s",
                video_id,
                result["video_format_id"], video_fmt.get("protocol"),
                video_fmt.get("ext"), video_fmt.get("vcodec"),
                result["video_mime"], video_fmt.get("height"),
                result["audio_format_id"], audio_fmt.get("protocol"),
                audio_fmt.get("ext"), audio_fmt.get("acodec"),
                result["audio_mime"], audio_fmt.get("abr")
            )
            return result

    async def _run_ffmpeg(self, command: list, video_id: str, duration=None, timeout: int = 900):
        """Run FFmpeg while reporting progress and retaining useful error output."""
        # FFmpeg writes machine-readable progress to stdout; stderr remains for errors.
        command = list(command)
        command[1:1] = ["-progress", "pipe:1", "-nostats", "-stats_period", "5"]
        logger.info(
            "Starting FFmpeg A/V merge for %s (timeout=%ss, expected_duration=%s)",
            video_id, timeout, duration
        )
        proc = await asyncio.create_subprocess_exec(
            *command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )
        stderr_tail = []

        async def read_progress():
            current = {}
            while True:
                raw = await proc.stdout.readline()
                if not raw:
                    break
                line = raw.decode(errors="replace").strip()
                if "=" not in line:
                    continue
                key, value = line.split("=", 1)
                current[key] = value
                if key == "progress":
                    elapsed = None
                    raw_time = current.get("out_time_us") or current.get("out_time_ms")
                    if raw_time:
                        try:
                            elapsed = int(raw_time) / 1_000_000
                        except ValueError:
                            pass
                    speed = current.get("speed", "unknown")
                    if duration and elapsed is not None and float(duration) > 0:
                        percent = min(100.0, elapsed / float(duration) * 100)
                        logger.info(
                            "FFmpeg merge progress for %s: %.1f%% (media_time=%.1fs, speed=%s)",
                            video_id, percent, elapsed, speed
                        )
                    elif elapsed is not None:
                        logger.info(
                            "FFmpeg merge progress for %s: media_time=%.1fs, speed=%s",
                            video_id, elapsed, speed
                        )
                    else:
                        logger.info("FFmpeg merge progress for %s: %s", video_id, value)
                    current = {}

        async def read_errors():
            while True:
                raw = await proc.stderr.readline()
                if not raw:
                    break
                stderr_tail.append(raw.decode(errors="replace").rstrip())
                if len(stderr_tail) > 40:
                    del stderr_tail[:-40]

        progress_task = asyncio.create_task(read_progress())
        stderr_task = asyncio.create_task(read_errors())
        try:
            await asyncio.wait_for(proc.wait(), timeout=timeout)
            await asyncio.gather(progress_task, stderr_task)
        except asyncio.TimeoutError:
            logger.error("FFmpeg merge timed out for %s after %ss", video_id, timeout)
            proc.kill()
            await proc.wait()
            await asyncio.gather(progress_task, stderr_task, return_exceptions=True)
            raise
        except Exception:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
            await asyncio.gather(progress_task, stderr_task, return_exceptions=True)
            raise

        error_text = "\n".join(stderr_tail)
        if proc.returncode == 0:
            logger.info("FFmpeg A/V merge process completed successfully for %s", video_id)
        else:
            logger.error(
                "FFmpeg exited for %s with code %s; stderr tail: %s",
                video_id, proc.returncode, error_text[-2000:] or "<empty>"
            )
        return proc.returncode, error_text

    async def get_playback_source(self, url: str) -> dict:
        """Resolve a browser-playable muxed URL or a cached FFmpeg-muxed file."""
        self._ensure_enabled()
        import tempfile
        import time

        video_id = self._extract_video_id(url)
        cache_dir = os.getenv("YOUTUBE_MEDIA_CACHE_DIR", "/tmp/youtube-media-cache")
        os.makedirs(cache_dir, exist_ok=True)
        ttl = max(300, int(os.getenv("YOUTUBE_MEDIA_CACHE_TTL", "21600")))
        max_cache_bytes = max(64 * 1024 * 1024, int(os.getenv("YOUTUBE_MEDIA_CACHE_MAX_BYTES", str(1024 * 1024 * 1024))))
        ext_candidates = [".mp4", ".webm", ".mkv"]

        # Remove expired/partial cache artifacts and enforce a disk ceiling.
        try:
            entries = []
            now = time.time()
            for name in os.listdir(cache_dir):
                candidate = os.path.join(cache_dir, name)
                if not os.path.isfile(candidate):
                    continue
                stat = os.stat(candidate)
                if name.endswith(".part"):
                    if now - stat.st_mtime > 3600:
                        try:
                            os.unlink(candidate)
                        except OSError:
                            pass
                    # Never count or evict an in-progress merge.
                    continue
                if now - stat.st_mtime > ttl:
                    try:
                        os.unlink(candidate)
                    except OSError:
                        pass
                    continue
                entries.append((stat.st_mtime, candidate, stat.st_size))
            total_bytes = sum(item[2] for item in entries)
            for _, candidate, size in sorted(entries):
                if total_bytes <= max_cache_bytes:
                    break
                # Keep the file currently requested; it is checked immediately below.
                if os.path.basename(candidate).startswith(video_id + "."):
                    continue
                try:
                    os.unlink(candidate)
                    total_bytes -= size
                except OSError:
                    pass
        except OSError as exc:
            logger.debug("YouTube media cache cleanup skipped: %s", exc)
        for ext in ext_candidates:
            path = os.path.join(cache_dir, video_id + ext)
            try:
                if os.path.isfile(path) and time.time() - os.path.getmtime(path) < ttl and os.path.getsize(path) > 0:
                    return {"kind": "file", "path": path}
            except OSError:
                pass

        # Serialize concurrent requests for the same video so a single FFmpeg
        # job populates the cache and all range requests reuse its final output.
        locks = getattr(self, "_merge_locks", None)
        if locks is None:
            self._merge_locks = {}
            locks = self._merge_locks
        lock = locks.setdefault(video_id, asyncio.Lock())
        async with lock:
            for ext in ext_candidates:
                path = os.path.join(cache_dir, video_id + ext)
                try:
                    if os.path.isfile(path) and time.time() - os.path.getmtime(path) < ttl and os.path.getsize(path) > 0:
                        return {"kind": "file", "path": path}
                except OSError:
                    pass

            info = await self.get_video_info(url)
            formats = info.get("formats", [])
            muxed = [
                f for f in formats if f.get("url")
                and f.get("vcodec") not in (None, "none")
                and f.get("acodec") not in (None, "none")
            ]
            if muxed:
                muxed.sort(key=lambda f: (f.get("height") or 0, f.get("tbr") or 0), reverse=True)
                key = f"{video_id}:best[acodec!=none][vcodec!=none]"
                self._stream_url_cache[key] = muxed[0]["url"]
                return {"kind": "url", "url": muxed[0]["url"]}

            video_formats = [
                f for f in formats
                if f.get("vcodec") not in (None, "none")
                and f.get("acodec") == "none"
            ]
            audio_formats = [
                f for f in formats
                if f.get("acodec") not in (None, "none")
                and f.get("vcodec") == "none"
            ]
            if not video_formats or not audio_formats:
                raise RuntimeError("YouTube did not provide usable muxed or separate audio/video formats")

            video_formats.sort(key=lambda f: (f.get("height") or 0, f.get("tbr") or 0), reverse=True)
            audio_formats.sort(key=lambda f: (f.get("abr") or 0, f.get("tbr") or 0), reverse=True)
            video_fmt, audio_fmt = video_formats[0], audio_formats[0]
            video_url, audio_url = video_fmt.get("url"), audio_fmt.get("url")
            logger.info(
                "Selected YouTube tracks for %s: video_format=%s video_codec=%s height=%s; "
                "audio_format=%s audio_codec=%s bitrate=%s",
                video_id, video_fmt.get("format_id"), video_fmt.get("vcodec"),
                video_fmt.get("height"), audio_fmt.get("format_id"),
                audio_fmt.get("acodec"), audio_fmt.get("abr")
            )
            format_selector = None
            if video_fmt.get("format_id") and audio_fmt.get("format_id"):
                format_selector = f"{video_fmt['format_id']}+{audio_fmt['format_id']}"
            if not video_url or not audio_url:
                # Resolve both selected DASH tracks in one yt-dlp invocation.
                if not format_selector:
                    raise RuntimeError("yt-dlp metadata omitted the selected audio/video format IDs")
                resolve_cmd, resolve_env = self._get_base_cmd()
                resolve_cmd.extend(["-g", "-f", format_selector, url])
                try:
                    out, err, return_code = await self._run_ytdlp(
                        resolve_cmd, resolve_env, timeout=45
                    )
                    resolved = [line.strip() for line in out.decode().splitlines() if line.strip()]
                    if return_code == 0 and len(resolved) == 2:
                        video_url, audio_url = resolved
                    else:
                        raise RuntimeError(err.decode(errors="replace")[-1000:] or "yt-dlp did not return two track URLs")
                finally:
                    self._cleanup_cookies()
            if not video_url or not audio_url:
                raise RuntimeError("Unable to resolve both YouTube media track URLs")
            vcodec = (video_fmt.get("vcodec") or "").lower()
            acodec = (audio_fmt.get("acodec") or "").lower()
            if ("avc" in vcodec or "h264" in vcodec) and ("mp4a" in acodec or "aac" in acodec):
                ext = ".mp4"
            elif any(x in vcodec for x in ("vp8", "vp9", "av01")) and any(x in acodec for x in ("opus", "vorbis")):
                ext = ".webm"
            else:
                ext = ".mkv"

            final_path = os.path.join(cache_dir, video_id + ext)
            fd, temp_path = tempfile.mkstemp(prefix=video_id + "-", suffix=ext + ".part", dir=cache_dir)
            os.close(fd)
            if not await self._check_ffmpeg():
                os.unlink(temp_path)
                raise RuntimeError("FFmpeg is required to combine YouTube audio and video streams")

            headers = (
                "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 Chrome/120.0.0.0 Safari/537.36\r\n"
                "Referer: https://www.youtube.com/\r\n"
            )
            cmd = [
                "ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
                "-headers", headers, "-rw_timeout", "120000000", "-i", video_url,
                "-headers", headers, "-rw_timeout", "120000000", "-i", audio_url,
                "-map", "0:v:0", "-map", "1:a:0", "-c", "copy",
            ]
            if ext == ".mp4":
                cmd.extend(["-movflags", "+faststart"])
            cmd.extend(["-f", {".mp4": "mp4", ".webm": "webm", ".mkv": "matroska"}[ext], temp_path])
            try:
                return_code, error_text = await self._run_ffmpeg(
                    cmd, video_id, duration=info.get("duration"), timeout=900
                )
                if return_code != 0:
                    expired_markers = ("403", "forbidden", "expired", "410 gone")
                    if format_selector and any(marker in error_text.lower() for marker in expired_markers):
                        # A signed DASH URL may expire between metadata extraction
                        # and FFmpeg opening it. Refresh both tracks once.
                        logger.warning("FFmpeg received an expired media URL; refreshing both tracks once")
                        refresh_cmd, refresh_env = self._get_base_cmd()
                        refresh_cmd.extend(["-g", "-f", format_selector, url])
                        fresh_out, fresh_err, refresh_return_code = await self._run_ytdlp(
                            refresh_cmd, refresh_env, timeout=45
                        )
                        fresh_urls = [line.strip() for line in fresh_out.decode().splitlines() if line.strip()]
                        self._cleanup_cookies()
                        if refresh_return_code != 0 or len(fresh_urls) != 2:
                            raise RuntimeError(fresh_err.decode(errors="replace")[-1200:] or "Unable to refresh expired audio/video URLs")
                        first_input = cmd.index("-i") + 1
                        second_input = cmd.index("-i", first_input + 1) + 1
                        cmd[first_input] = fresh_urls[0]
                        cmd[second_input] = fresh_urls[1]
                        return_code, error_text = await self._run_ffmpeg(
                            cmd, video_id, duration=info.get("duration"), timeout=900
                        )
                    if return_code != 0:
                        raise RuntimeError(error_text[-1500:] or "FFmpeg mux failed")
                if not os.path.isfile(temp_path) or os.path.getsize(temp_path) == 0:
                    raise RuntimeError("FFmpeg completed without producing a media file")
                os.replace(temp_path, final_path)
                logger.info("Created cached A/V output for %s (%s bytes)", video_id, os.path.getsize(final_path))
                return {"kind": "file", "path": final_path}
            except asyncio.TimeoutError:
                # _run_ffmpeg owns and terminates its subprocess on timeout.
                try:
                    os.unlink(temp_path)
                except OSError:
                    pass
                raise RuntimeError("FFmpeg A/V merge timed out after 15 minutes")
            except Exception:
                try:
                    os.unlink(temp_path)
                except OSError:
                    pass
                raise
            finally:
                # Remove only idle locks; never discard a lock while another
                # request may be waiting on it.
                if len(self._merge_locks) > 100:
                    for lock_key, candidate_lock in list(self._merge_locks.items()):
                        if lock_key != video_id and not candidate_lock.locked():
                            self._merge_locks.pop(lock_key, None)
                            if len(self._merge_locks) <= 100:
                                break
    async def stream_video(
        self,
        url: str,
        start: int = 0,
        end: Optional[int] = None,
        chunk_size: int = 512 * 1024,
        quality: str = "best[acodec!=none][vcodec!=none]"
    ) -> AsyncGenerator[bytes, None]:
        """Stream video content by proxying direct URL from yt-dlp."""
        self._ensure_enabled()
        
        try:
            # Get direct stream URL
            stream_url = await self.get_stream_url(url, quality)
            if not stream_url:
                raise Exception("No stream URL found")
            
            logger.info("Streaming YouTube video via direct URL: %s...", stream_url[:50])
            
            # Use aiohttp to proxy the stream with same headers/cookies as yt-dlp
            import aiohttp
            
            headers = {
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
                "Referer": "https://www.youtube.com/",
                "Accept-Language": "en-US,en;q=0.9",
                "Origin": "https://www.youtube.com",
            }
            if start or end:
                range_val = f"bytes={start}-"
                if end is not None:
                    range_val += str(end)
                headers["Range"] = range_val
            
            # Prepare cookies for the streaming request
            cookie_path = self._prepare_cookies()
            cookie_jar = load_aiohttp_cookie_jar(cookie_path)
            
            timeout = aiohttp.ClientTimeout(total=300, connect=30, sock_read=30)
            
            connector = aiohttp.TCPConnector(limit=10)
            async with aiohttp.ClientSession(
                timeout=timeout,
                connector=connector,
                cookie_jar=cookie_jar
            ) as session:
                async with session.get(stream_url, headers=headers) as resp:
                    if resp.status in (403, 410):
                        # Signed YouTube URLs expire. Invalidate both metadata
                        # and URL caches, then perform exactly one fresh extraction.
                        logger.warning("Got %s; invalidating expired YouTube URL and retrying once", resp.status)
                        video_id = self._extract_video_id(url)
                        self._info_cache.pop(video_id, None)
                        self._stream_url_cache.pop(f"{video_id}:{quality}", None)
                        self._cleanup_cookies()
                        stream_url = await self.get_stream_url(url, quality)
                        if not stream_url:
                            raise Exception("No stream URL found on retry")
                        logger.info("Retrying with fresh URL: %s...", stream_url[:50])
                        async with session.get(stream_url, headers=headers) as resp2:
                            if resp2.status not in (200, 206):
                                logger.error("Retry failed: %s", resp2.status)
                                raise Exception(f"Stream request failed: {resp2.status}")
                            # Add timeout for chunk reading
                            async for chunk in self._iter_chunks_with_timeout(resp2.content, chunk_size, 30.0):
                                if not chunk:
                                    continue
                                yield chunk
                            return
                    elif resp.status not in (200, 206):
                        # Log response headers for debugging
                        logger.error("Stream request failed: %s, headers: %s", resp.status, dict(resp.headers))
                        raise Exception(f"Stream request failed: {resp.status}")
                    
                    # Add timeout for chunk reading
                    async for chunk in self._iter_chunks_with_timeout(resp.content, chunk_size, 30.0):
                        if not chunk:
                            continue
                        yield chunk
        finally:
            self._cleanup_cookies()

    async def _iter_chunks_with_timeout(self, content, chunk_size: int, timeout: float):
        """Iterate chunks with per-chunk timeout to prevent infinite hanging."""
        while True:
            try:
                chunk = await asyncio.wait_for(content.read(chunk_size), timeout=timeout)
            except asyncio.TimeoutError:
                logger.warning("Chunk read timeout, stopping stream")
                break
            if not chunk:
                break
            yield chunk


# Module-level singleton instance
_youtube_streamer_instance: Optional[YouTubeStreamer] = None

async def get_youtube_streamer() -> YouTubeStreamer:
    """Get or create YouTube streamer instance (singleton)."""
    global _youtube_streamer_instance
    if _youtube_streamer_instance is None:
        _youtube_streamer_instance = YouTubeStreamer()
    return _youtube_streamer_instance