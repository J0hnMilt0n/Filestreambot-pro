# Dynamic YouTube proxy pool

The experimental branch can maintain a MongoDB-backed pool of public HTTP proxies that support HTTPS CONNECT.

## How it works

- A background asyncio task starts with the web service; it does not run in the playback request.
- It reads the refreshed HTTPS-capable HTTP proxy list from the ProxyScrape free-list mirror.
- Candidates are checked against `https://www.youtube.com/robots.txt`, then stored in MongoDB collection `youtube_proxies`.
- Only recently checked, network-reachable candidates are offered to yt-dlp. The best measured latency/score is tried first.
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
| `YOUTUBE_PROXY_SCAN_CONCURRENCY` | `20` | Concurrent HTTPS reachability checks |
| `YOUTUBE_PROXY_SOURCE_URL` | ProxyScrape HTTPS-capable HTTP JSON list | Override the candidate-list source |

No Koyeb environment change is required if `DATABASE_URL` is already configured.

## MongoDB fields

Records include a stable hash ID, proxy URL, source metadata, status, measured latency, score, last-seen/check/success timestamps, success/failure counters, last error, and cooldown timestamp.

## Safety and limitations

These are public, unauthenticated proxies. They are untrusted, often short-lived, and may be slow or already blocked by YouTube. Never add private credentials to the source list. TLS certificate verification remains enabled for yt-dlp and aiohttp requests so a proxy cannot silently impersonate YouTube and read cookie traffic.

A successful `robots.txt` check means only that the proxy can reach YouTube over HTTPS; it does not guarantee that YouTube will allow yt-dlp extraction from that exit IP. Runtime extraction results are therefore the stronger signal. If every candidate fails, the existing configured fallback is retained; if no proxy is configured, the existing direct-connection fallback remains.
