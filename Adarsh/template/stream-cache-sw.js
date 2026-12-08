/* Persistent per-viewer video cache. Range playback stays HTTP-compatible. */
const DB_NAME = "filestream-range-cache";
const DB_VERSION = 1;
const STORE = "ranges";
const MAX_CACHE_BYTES = 512 * 1024 * 1024;
const PREFETCH_RANGE_BYTES = 4 * 1024 * 1024;
const PREFETCH_CONCURRENCY = 3;
const inflightSegments = new Map();
const MAX_SEGMENT_ATTEMPTS = 4;
const prefetches = new Map();

function openDb() {
  return new Promise((resolve, reject) => {
    const request = indexedDB.open(DB_NAME, DB_VERSION);
    request.onupgradeneeded = () => {
      const db = request.result;
      if (!db.objectStoreNames.contains(STORE)) {
        const store = db.createObjectStore(STORE, { keyPath: "key" });
        store.createIndex("url", "url", { unique: false });
        store.createIndex("created", "created", { unique: false });
      }
    };
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
}

async function getRanges(url) {
  const db = await openDb();
  return new Promise((resolve, reject) => {
    const tx = db.transaction(STORE, "readonly");
    const req = tx.objectStore(STORE).index("url").getAll(url);
    req.onsuccess = () => resolve(req.result || []);
    req.onerror = () => reject(req.error);
  });
}

async function saveRange(url, start, end, total, contentType, bytes) {
  const db = await openDb();
  await new Promise((resolve, reject) => {
    const tx = db.transaction(STORE, "readwrite");
    tx.objectStore(STORE).put({
      key: url + "|" + start + "|" + end,
      url, start, end, total, contentType, bytes, created: Date.now()
    });
    tx.oncomplete = resolve;
    tx.onerror = () => reject(tx.error);
  });
  await trimCache(db);
}

async function trimCache(db) {
  const records = await new Promise((resolve, reject) => {
    const tx = db.transaction(STORE, "readonly");
    const req = tx.objectStore(STORE).getAll();
    req.onsuccess = () => resolve(req.result || []);
    req.onerror = () => reject(req.error);
  });
  let size = records.reduce((sum, item) => sum + (item.bytes?.byteLength || 0), 0);
  if (size <= MAX_CACHE_BYTES) return;
  records.sort((a, b) => a.created - b.created);
  const tx = db.transaction(STORE, "readwrite");
  const store = tx.objectStore(STORE);
  for (const item of records) {
    if (size <= MAX_CACHE_BYTES) break;
    store.delete(item.key);
    size -= item.bytes?.byteLength || 0;
  }
}

function rangeCovered(records, start, end) {
  let cursor = start;
  const sorted = records.filter(item => item.end >= start && item.start <= end)
    .sort((a, b) => a.start - b.start);
  for (const item of sorted) {
    if (item.start > cursor) return false;
    if (item.end >= cursor) cursor = item.end + 1;
    if (cursor > end) return true;
  }
  return false;
}

function missingRanges(records, start, end) {
  const sorted = records.filter(item => item.end >= start && item.start <= end)
    .sort((a, b) => a.start - b.start);
  const gaps = [];
  let cursor = start;
  for (const item of sorted) {
    if (item.start > cursor) gaps.push({ start: cursor, end: Math.min(end, item.start - 1) });
    cursor = Math.max(cursor, item.end + 1);
    if (cursor > end) break;
  }
  if (cursor <= end) gaps.push({ start: cursor, end });
  return gaps;
}

function uniqueCachedBytes(records, total) {
  const intervals = records.map(item => ({
    start: Math.max(0, item.start),
    end: Math.min(total - 1, item.end)
  })).filter(item => item.end >= item.start).sort((a, b) => a.start - b.start);
  let bytes = 0;
  let start = null;
  let end = null;
  for (const item of intervals) {
    if (start === null) {
      start = item.start;
      end = item.end;
    } else if (item.start <= end + 1) {
      end = Math.max(end, item.end);
    } else {
      bytes += end - start + 1;
      start = item.start;
      end = item.end;
    }
  }
  if (start !== null) bytes += end - start + 1;
  return bytes;
}

function cachedResponse(records, start, requestedEnd) {
  const sorted = records.filter(item => item.end >= start).sort((a, b) => a.start - b.start);
  let cursor = start;
  let total = null;
  let contentType = "application/octet-stream";
  const pieces = [];
  for (const item of sorted) {
    if (item.start > cursor) break;
    if (item.end < cursor) continue;
    const takeEnd = requestedEnd === null ? item.end : Math.min(item.end, requestedEnd);
    if (takeEnd < cursor) continue;
    pieces.push(item.bytes.slice(cursor - item.start, takeEnd - item.start + 1));
    cursor = takeEnd + 1;
    total = item.total;
    contentType = item.contentType || contentType;
    if (requestedEnd !== null && cursor > requestedEnd) break;
  }
  if (!pieces.length || (requestedEnd !== null && cursor <= requestedEnd)) return null;
  const length = pieces.reduce((sum, part) => sum + part.byteLength, 0);
  const bytes = new Uint8Array(length);
  let position = 0;
  for (const part of pieces) {
    bytes.set(part, position);
    position += part.byteLength;
  }
  const end = cursor - 1;
  return new Response(bytes, {
    status: 206,
    headers: {
      "Content-Type": contentType,
      "Accept-Ranges": "bytes",
      "Content-Length": String(bytes.byteLength),
      "Content-Range": "bytes " + start + "-" + end + "/" + (total ?? "*"),
      "X-Stream-Cache": "HIT"
    }
  });
}

async function notify(url, type, cachedBytes, total, message) {
  const windows = await self.clients.matchAll({ type: "window", includeUncontrolled: true });
  const percent = total > 0 ? Math.min(100, Math.floor(cachedBytes * 100 / total)) : 0;
  for (const client of windows) {
    client.postMessage({ type, url, cachedBytes, total, percent, message });
  }
}

function delay(ms) {
  return new Promise(resolve => setTimeout(resolve, ms));
}

async function fetchAndSaveGap(url, gap, total, contentType) {
  const key = url + "|" + gap.start + "|" + gap.end;
  if (inflightSegments.has(key)) return inflightSegments.get(key);

  const task = (async () => {
    let lastError;
    for (let attempt = 1; attempt <= MAX_SEGMENT_ATTEMPTS; attempt += 1) {
      try {
        const response = await fetch(url, {
          headers: { Range: "bytes=" + gap.start + "-" + gap.end },
          credentials: "same-origin",
          cache: "no-store"
        });
        if (response.status !== 206) {
          throw new Error("Expected HTTP 206, received " + response.status);
        }
        const header = response.headers.get("Content-Range");
        const parsed = header && header.match(/^bytes (\d+)-(\d+)\/(\d+|\*)$/);
        if (!parsed) throw new Error("Missing or invalid Content-Range");
        const actualStart = Number(parsed[1]);
        const actualEnd = Number(parsed[2]);
        const actualTotal = parsed[3] === "*" ? total : Number(parsed[3]);
        if (actualStart !== gap.start || actualEnd !== gap.end || actualTotal !== total) {
          throw new Error("Range response did not match the requested segment");
        }
        const bytes = new Uint8Array(await response.arrayBuffer());
        if (bytes.byteLength !== gap.end - gap.start + 1) {
          throw new Error("Segment length did not match Content-Range");
        }
        await saveRange(url, gap.start, gap.end, total,
          response.headers.get("Content-Type") || contentType, bytes);
        return;
      } catch (error) {
        lastError = error;
        console.warn("Video cache segment attempt " + attempt + " failed", error);
        if (attempt < MAX_SEGMENT_ATTEMPTS) await delay(750 * (2 ** (attempt - 1)));
      }
    }
    throw lastError || new Error("Unable to cache video segment");
  })();

  inflightSegments.set(key, task);
  try {
    return await task;
  } finally {
    inflightSegments.delete(key);
  }
}

async function prefetchWindow(url, windowStart, total, contentType) {
  const windowEnd = Math.min(total - 1, windowStart + PREFETCH_RANGE_BYTES - 1);
  let records = await getRanges(url);
  const gaps = missingRanges(records, windowStart, windowEnd);

  for (let index = 0; index < gaps.length; index += PREFETCH_CONCURRENCY) {
    const batch = gaps.slice(index, index + PREFETCH_CONCURRENCY);
    await Promise.all(batch.map(gap => fetchAndSaveGap(url, gap, total, contentType)));
    records = await getRanges(url);
    await notify(url, "CACHE_PROGRESS", uniqueCachedBytes(records, total), total);
  }
}
async function prefetchWholeFile(url, total, contentType, priorityByte = 0) {
  if (!Number.isFinite(total) || total <= 0 || total > MAX_CACHE_BYTES) return;

  const priorityWindow = Math.min(
    Math.floor(Math.max(0, priorityByte) / PREFETCH_RANGE_BYTES) * PREFETCH_RANGE_BYTES,
    Math.max(0, Math.floor((total - 1) / PREFETCH_RANGE_BYTES) * PREFETCH_RANGE_BYTES)
  );

  const existing = prefetches.get(url);
  if (existing) {
    // A seek during background caching must not wait for the sequential
    // prefetch cursor to reach that part of the file. Fill the seek's window
    // immediately; inflightSegments prevents duplicate identical requests.
    const priorityTask = prefetchWindow(url, priorityWindow, total, contentType)
      .catch(error => console.warn("Priority seek cache failed", error));
    return Promise.all([existing, priorityTask]);
  }

  const task = (async () => {
    try {
      const starts = [];
      for (let start = priorityWindow; start < total; start += PREFETCH_RANGE_BYTES) starts.push(start);
      for (let start = 0; start < priorityWindow; start += PREFETCH_RANGE_BYTES) starts.push(start);

      for (const windowStart of starts) {
        await prefetchWindow(url, windowStart, total, contentType);
      }

      const records = await getRanges(url);
      const cachedBytes = uniqueCachedBytes(records, total);
      if (rangeCovered(records, 0, total - 1)) {
        await notify(url, "CACHE_COMPLETE", total, total);
      } else {
        await notify(url, "CACHE_PAUSED", cachedBytes, total,
          "Caching paused. Keep this player open and retry playback to resume.");
      }
    } catch (error) {
      console.warn("Background full-video cache paused", error);
      const records = await getRanges(url).catch(() => []);
      await notify(url, "CACHE_PAUSED", uniqueCachedBytes(records, total), total,
        "Caching paused temporarily. Retry playback to resume.");
    } finally {
      prefetches.delete(url);
    }
  })();
  prefetches.set(url, task);
  return task;
}
async function handleRequest(request, trackCachePromise) {
  const range = request.headers.get("Range");
  const url = request.url;

  // A media element may begin with an un-ranged GET. Never pass that through
  // to /watch/: the origin correctly treats it as a full-file 200 response,
  // which caused every player reload to download the entire Telegram file.
  // Convert the initial request into a bounded first window instead.
  if (!range) {
    const firstEnd = PREFETCH_RANGE_BYTES - 1;
    const records = await getRanges(url).catch(() => []);
    const knownTotal = records.find(item => Number.isFinite(item.total))?.total;
    const initialEnd = knownTotal ? Math.min(firstEnd, knownTotal - 1) : firstEnd;
    const hit = cachedResponse(records, 0, initialEnd);
    if (hit) {
      const contentRange = hit.headers.get("Content-Range");
      const parsed = contentRange && contentRange.match(/^bytes 0-(\d+)\/(\d+|\*)$/);
      const total = parsed && parsed[2] !== "*" ? Number(parsed[2]) : null;
      if (total && total <= MAX_CACHE_BYTES) {
        const contentType = hit.headers.get("Content-Type") || "application/octet-stream";
        trackCachePromise(prefetchWholeFile(url, total, contentType, firstEnd + 1));
      }
      return hit;
    }

    const headers = new Headers(request.headers);
    headers.set("Range", "bytes=0-" + firstEnd);
    const rangedRequest = new Request(request, { headers });
    const response = await fetch(rangedRequest);
    if (response.status !== 206) {
      return new Response("The video server did not return a partial response.", {
        status: 502,
        headers: { "Content-Type": "text/plain; charset=utf-8", "Cache-Control": "no-store" }
      });
    }

    const contentRange = response.headers.get("Content-Range");
    const parsed = contentRange && contentRange.match(/^bytes 0-(\d+)\/(\d+|\*)$/);
    if (!parsed || parsed[2] === "*") {
      return new Response("The video server returned invalid range metadata.", {
        status: 502,
        headers: { "Content-Type": "text/plain; charset=utf-8", "Cache-Control": "no-store" }
      });
    }

    const actualEnd = Number(parsed[1]);
    const total = Number(parsed[2]);
    if (!Number.isFinite(total) || total <= 0 || actualEnd < 0 ||
        actualEnd >= total || actualEnd > firstEnd) {
      return new Response("The video server returned an invalid initial range.", {
        status: 502,
        headers: { "Content-Type": "text/plain; charset=utf-8", "Cache-Control": "no-store" }
      });
    }

    const contentType = response.headers.get("Content-Type") || "application/octet-stream";
    const cachePromise = response.clone().arrayBuffer().then(async buffer => {
      if (buffer.byteLength !== actualEnd + 1) {
        throw new Error("Initial video segment length did not match Content-Range");
      }
      await saveRange(url, 0, actualEnd, total, contentType, new Uint8Array(buffer));
      if (total <= MAX_CACHE_BYTES) {
        await prefetchWholeFile(url, total, contentType, actualEnd + 1);
      }
    }).catch(error => console.warn("Initial video segment cache/prefetch failed", error));
    trackCachePromise(cachePromise);
    return response;
  }

  if (!/^bytes=\d+-\d*$/.test(range)) return fetch(request);

  const match = range.match(/^bytes=(\d+)-(\d*)$/);
  const start = Number(match[1]);
  const requestedEnd = match[2] ? Number(match[2]) : null;
  try {
    const records = await getRanges(url);
    const hit = cachedResponse(records, start, requestedEnd);
    if (hit) {
      const total = Number(hit.headers.get("Content-Range")?.split("/")[1]);
      if (Number.isFinite(total) && total > 0 && total <= MAX_CACHE_BYTES) {
        const contentType = hit.headers.get("Content-Type") || "application/octet-stream";
        trackCachePromise(prefetchWholeFile(url, total, contentType,
          requestedEnd === null ? start : requestedEnd + 1));
      }
      return hit;
    }
  } catch (error) {
    console.warn("Stream cache read failed", error);
  }

  const response = await fetch(request);
  if (response.status === 206) {
    const contentRange = response.headers.get("Content-Range");
    const parsed = contentRange && contentRange.match(/^bytes (\d+)-(\d+)\/(\d+|\*)$/);
    if (parsed) {
      const actualStart = Number(parsed[1]);
      const actualEnd = Number(parsed[2]);
      const total = parsed[3] === "*" ? null : Number(parsed[3]);
      const contentType = response.headers.get("Content-Type") || "application/octet-stream";
      const cachePromise = response.clone().arrayBuffer().then(async buffer => {
        await saveRange(url, actualStart, actualEnd, total,
          contentType, new Uint8Array(buffer));
        if (total && total <= MAX_CACHE_BYTES) {
          await prefetchWholeFile(url, total, contentType, actualEnd + 1);
        }
      }).catch(error => console.warn("Stream cache write/prefetch failed", error));
      trackCachePromise(cachePromise);
    }
  }
  return response;
}

self.addEventListener("install", event => event.waitUntil(self.skipWaiting()));
self.addEventListener("activate", event => event.waitUntil(self.clients.claim()));
self.addEventListener("fetch", event => {
  const url = new URL(event.request.url);
  if (url.origin !== self.location.origin ||
      (event.request.method !== "GET" && event.request.method !== "HEAD")) return;

  // YouTube fallback is a synchronized pair of independent audio/video
  // resources, not one cacheable Telegram file. Let both /youtube/* track
  // requests and the legacy /watch/youtube?id=... navigation bypass this
  // single-resource IndexedDB range cache entirely.
  const youtubeId = url.searchParams.get("id") || "";
  const youtubeFallback = url.pathname === "/watch/youtube" ||
    /^[A-Za-z0-9_-]{11}$/.test(youtubeId) ||
    /(?:youtube\.com\/watch\?v=|youtu\.be\/)[A-Za-z0-9_-]{11}/i.test(youtubeId);
  if (youtubeFallback || !url.pathname.startsWith("/watch/")) return;
  if (event.request.method === "HEAD") return;

  let finishLifetime;
  const lifetime = new Promise(resolve => { finishLifetime = resolve; });
  event.waitUntil(lifetime);
  event.respondWith((async () => {
    let tracked = false;
    try {
      const response = await handleRequest(event.request, promise => {
        tracked = true;
        promise.then(finishLifetime, finishLifetime);
      });
      if (!tracked) finishLifetime();
      return response;
    } catch (error) {
      finishLifetime();
      throw error;
    }
  })());
});
