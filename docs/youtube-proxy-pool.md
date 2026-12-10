# Dynamic YouTube proxy pool

The experimental branch can maintain a MongoDB-backed pool of public HTTP proxies that support HTTPS CONNECT.

## How it works

- A background asyncio task starts with the web service; it does not run in the playback request.
- It reads the refreshed HTTPS-capable HTTP proxy list from the ProxyScrape free-list mirror.
- Each candidate is validated by running a lightweight `yt-dlp` metadata extraction for a configurable public test video through that proxy; only successful extractions are marked healthy.
- Only recently yt-dlp-validated candidates are offered to playback extraction. The best measured extraction latency/score is tried first.
- yt-dlp success/failure is written back to MongoDB. Runtime failures move a proxy into a 30-minute cooldown.
- The same proxy selected during extraction remains attached to the extracted track source so the existing media-range route can use the same egress IP.
- `YOUTUBE_PROXY_1` and `YOUTUBE_PROXY_2` remain as migration fallbacks after database candidates.

The scanner currently admits HTTP proxies marked as HTTPS-capable. SOCKS candidates are deliberately excluded because the existing aiohttp media-range path uses aiohttp's native HTTP proxy support.

## Required configuration

The application already uses `DATABASE_URL` for MongoDB user data. The proxy manager creates its own `youtube_proxies` collection in the existing `Var.name` database; no separate database or schema migration is needed.

## Optional configuration

| Environment variable | Default | Purpose |
| --- | --- | --- |
| `YOUTUBE_PROXY_REFRESH_SECONDS` | `1800` | Background refresh interval (minimum 5 minutes) |
| `YOUTUBE_PROXY_SCAN_LIMIT` | `150` | Maximum candidates considered per refresh |
| `YOUTUBE_PROXY_SCAN_CONCURRENCY` | `20` | Concurrent yt-dlp extraction probes |
| `YOUTUBE_PROXY_SOURCE_URL` | ProxyScrape HTTPS-capable HTTP JSON list | Override the candidate-list source |
| `YOUTUBE_PROXY_TEST_VIDEO_URL` | `https://www.youtube.com/watch?v=BaW_jenozKc` | Public video used for background yt-dlp extraction checks |
| `YT_DLP_PATH` | `yt-dlp` | yt-dlp executable used by the background validator |

No Koyeb environment change is required if `DATABASE_URL` is already configured.

## MongoDB fields

Records include a stable hash ID, proxy URL, source metadata, status, measured latency, score, last-seen/check/success timestamps, success/failure counters, last error, and cooldown timestamp.

## Safety and limitations

These are public, unauthenticated proxies. They are untrusted, often short-lived, and may be slow or already blocked by YouTube. Never add private credentials to the source list. TLS certificate verification remains enabled for yt-dlp and aiohttp requests so a proxy cannot silently impersonate YouTube and read cookie traffic.

The background validator runs yt-dlp itself, so a proxy is admitted only when YouTube metadata extraction succeeds for the configured test video. This is a stronger signal than a basic HTTPS reachability check, but it still cannot guarantee every future video or playback request will work. Runtime extraction results continue to update proxy health. If every candidate fails, the existing configured fallback is retained; if no proxy is configured, the existing direct-connection fallback remains.


## Check which proxy is fastest

Run the report from the repository root on a machine that has the project's dependencies installed and can reach the same MongoDB database:

```bash
python -m Adarsh.utils.youtube_proxy_report
```

It reads `DATABASE_URL` and the existing `name` database-name variable (default: `file2linkbot`). The report ranks yt-dlp-healthy proxies first, then by measured yt-dlp metadata-extraction latency (lower is faster), with observed runtime success rate as a tie-breaker. It prints each proxy's status, latency, runtime successes/failures, country and last validation time.

The playback selector uses the same ordering: lowest recent extraction latency first, then runtime success rate. A proxy with no runtime attempts has no runtime success-rate sample and is not treated as having a measured 100% success rate.

**Important:** the latency is time to complete yt-dlp metadata extraction through the proxy, not ping time or sustained video throughput. A proxy may extract metadata quickly but still deliver media slowly. The report deliberately does not label this as playback speed because the current streamer does not yet record per-proxy media throughput.
