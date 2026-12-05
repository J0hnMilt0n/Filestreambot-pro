/* Persistent per-viewer video cache. Range playback stays HTTP-compatible. */
const DB_NAME = "filestream-range-cache";
const DB_VERSION = 1;
const STORE = "ranges";
const MAX_CACHE_BYTES = 512 * 1024 * 1024;
const PREFETCH_RANGE_BYTES = 4 * 1024 * 1024;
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

async function notify(url, type, cachedBytes, total) {
  const windows = await self.clients.matchAll({ type: "window", includeUncontrolled: true });
  const percent = total > 0 ? Math.min(100, Math.floor(cachedBytes * 100 / total)) : 0;
  for (const client of windows) {
    client.postMessage({ type, url, cachedBytes, total, percent });
  }
}

async function prefetchWholeFile(url, total, contentType) {
  if (!Number.isFinite(total) || total <= 0 || total > MAX_CACHE_BYTES) return;
  if (prefetches.has(url)) return prefetches.get(url);

  const task = (async () => {
    try {
      for (let start = 0; start < total; start += PREFETCH_RANGE_BYTES) {
        const end = Math.min(total - 1, start + PREFETCH_RANGE_BYTES - 1);
        let records = await getRanges(url);
        if (rangeCovered(records, start, end)) continue;

        const response = await fetch(url, {
          headers: { Range: "bytes=" + start + "-" + end },
          credentials: "same-origin",
          cache: "no-store"
        });
        if (response.status !== 206) {
          console.warn("Full-video cache stopped: range response was", response.status);
          return;
        }
        const header = response.headers.get("Content-Range");
        const parsed = header && header.match(/^bytes (\d+)-(\d+)\/(\d+|\*)$/);
        if (!parsed) return;

        const actualStart = Number(parsed[1]);
        const actualEnd = Number(parsed[2]);
        if (actualStart !== start || actualEnd < actualStart) return;
        const bytes = new Uint8Array(await response.arrayBuffer());
        await saveRange(url, actualStart, actualEnd,
          parsed[3] === "*" ? total : Number(parsed[3]),
          response.headers.get("Content-Type") || contentType, bytes);

        records = await getRanges(url);
        const cachedBytes = records.reduce((sum, item) => sum + (item.bytes?.byteLength || 0), 0);
        await notify(url, "CACHE_PROGRESS", cachedBytes, total);
      }
      const records = await getRanges(url);
      if (rangeCovered(records, 0, total - 1)) {
        await notify(url, "CACHE_COMPLETE", total, total);
      }
    } catch (error) {
      console.warn("Background full-video cache failed", error);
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

  if (!range || !/^bytes=\d+-\d*$/.test(range)) {
    const response = await fetch(request);
    if (response.status === 200) {
      const total = Number(response.headers.get("Content-Length"));
      if (Number.isFinite(total) && total > 0 && total <= MAX_CACHE_BYTES) {
        const contentType = response.headers.get("Content-Type") || "application/octet-stream";
        const cachePromise = response.clone().arrayBuffer().then(buffer =>
          saveRange(url, 0, total - 1, total, contentType, new Uint8Array(buffer))
        ).then(() => notify(url, "CACHE_COMPLETE", total, total))
          .catch(error => console.warn("Full response cache write failed", error));
        trackCachePromise(cachePromise);
      }
    }
    return response;
  }

  const match = range.match(/^bytes=(\d+)-(\d*)$/);
  const start = Number(match[1]);
  const requestedEnd = match[2] ? Number(match[2]) : null;
  try {
    const records = await getRanges(url);
    const hit = cachedResponse(records, start, requestedEnd);
    if (hit) return hit;
  } catch (error) {
    console.warn("Stream cache read failed", error);
  }

  const response = await fetch(request);
  if (response.status === 206) {
    const contentRange = response.headers.get("Content-Range");
    const parsed = contentRange && contentRange.match(/^bytes (\d+)-(\d+)\/(\d+|\*)$/);
    if (parsed) {
      const total = parsed[3] === "*" ? null : Number(parsed[3]);
      const contentType = response.headers.get("Content-Type") || "application/octet-stream";
      const cachePromise = response.clone().arrayBuffer().then(async buffer => {
        await saveRange(url, Number(parsed[1]), Number(parsed[2]), total,
          contentType, new Uint8Array(buffer));
        if (total && total <= MAX_CACHE_BYTES) {
          await prefetchWholeFile(url, total, contentType);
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
  if (url.origin !== self.location.origin || !url.pathname.startsWith("/watch/") ||
      (event.request.method !== "GET" && event.request.method !== "HEAD")) return;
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
