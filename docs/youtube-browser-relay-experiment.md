# YouTube browser-relay experiment

## Goal

Determine whether a browser can provide the network path for YouTube extraction requests initiated by the Koyeb-hosted `yt-dlp` process, without changing production playback or Telegram streaming.

## Current conclusion

A normal web page cannot be treated as a general HTTP/SOCKS proxy. The browser's Fetch API enforces CORS. A WebSocket from the browser to Koyeb does not remove that restriction: if Koyeb asks the browser to fetch a YouTube URL, the browser still needs permission to read the cross-origin response.

yt-dlp supports conventional HTTP/HTTPS/SOCKS proxies through its `--proxy` option, but a browser page is not itself such a proxy endpoint.

## Probe

After deploying this branch to a test Koyeb service, open:

`/youtube-browser-proxy-test`

1. Run **Test YouTube CORS access**. This checks whether the current browser can read two public YouTube endpoints using CORS fetch.
2. If a temporary signed `googlevideo.com` media URL is available from a controlled yt-dlp test, paste it into the optional field and run the one-byte Range test.
3. Do not share signed media URLs. They may contain temporary access tokens.

A failed fetch is expected to appear as a browser CORS/network error. The test intentionally does not route arbitrary URLs through Koyeb and does not send the entered URL to the server.

## What this does not change

- Does not enable yt-dlp or alter `DISABLE_YT_DLP`.
- Does not change Telegram ByteStreamer, Telethon, Pyrogram, or media range handling.
- Does not extract, cache, or proxy YouTube media.
- Does not change the production branch.

## Next step

If direct browser fetch is blocked, a browser-page relay is not viable for those endpoints. Alternatives are a conventional server-side proxy reachable by yt-dlp, a supported browser extension/native proxy (not suitable as a general mobile-web solution), or the official YouTube iframe player.
