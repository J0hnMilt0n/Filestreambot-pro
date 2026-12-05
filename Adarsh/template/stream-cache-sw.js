/* Range cache for the FilestreamBot player. Stores only successfully received byte ranges. */
const DB_NAME = "filestream-range-cache";
const DB_VERSION = 1;
const STORE = "ranges";
const MAX_CACHE_BYTES = 256 * 1024 * 1024;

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
    const request = tx.objectStore(STORE).index("url").getAll(url);
    request.onsuccess = () => resolve(request.result || []);
    request.onerror = () => reject(request.error);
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
    const request = tx.objectStore(STORE).getAll();
    request.onsuccess = () => resolve(request.result || []);
    request.onerror = () => reject(request.error);
  });
  let totalBytes = records.reduce((sum, item) => sum + (item.bytes?.byteLength || 0), 0);
  if (totalBytes <= MAX_CACHE_BYTES) return;
  records.sort((a, b) => a.created - b.created);
  const tx = db.transaction(STORE, "readwrite");
  const store = tx.objectStore(STORE);
  for (const item of records) {
    if (totalBytes <= MAX_CACHE_BYTES) break;
    store.delete(item.key);
    totalBytes -= item.bytes?.byteLength || 0;
  }
}

function cachedResponse(records, start, requestedEnd, contentType) {
  const sorted = records.filter(item => item.end >= start).sort((a, b) => a.start - b.start);
  let cursor = start;
  let total = null;
  const pieces = [];
  for (const item of sorted) {
    if (item.start > cursor) break;
    if (item.end < cursor) continue;
    const localStart = cursor - item.start;
    const availableEnd = item.end;
    const takeEnd = requestedEnd === null ? availableEnd : Math.min(availableEnd, requestedEnd);
    if (takeEnd < cursor) continue;
    pieces.push(item.bytes.slice(localStart, takeEnd - item.start + 1));
    cursor = takeEnd + 1;
    total = item.total;
    if (requestedEnd !== null && cursor > requestedEnd) break;
    if (requestedEnd === null) {
      const next = sorted.find(candidate => candidate.start <= cursor && candidate.end >= cursor);
      if (!next) break;
    }
  }
  if (!pieces.length) return null;
  if (requestedEnd !== null && cursor <= requestedEnd) return null;
  const length = pieces.reduce((sum, part) => sum + part.byteLength, 0);
  const bytes = new Uint8Array(length);
  let position = 0;
  for (const part of pieces) {
    bytes.set(part, position);
    position += part.byteLength;
  }
  const end = cursor - 1;
  const headers = new Headers({
    "Content-Type": contentType || "application/octet-stream",
    "Accept-Ranges": "bytes",
    "Content-Length": String(bytes.byteLength),
    "Content-Range": "bytes " + start + "-" + end + "/" + (total ?? "*"),
    "X-Stream-Cache": "HIT"
  });
  return new Response(bytes, { status: 206, headers });
}

async function handleRange(request, trackCachePromise) {
  const range = request.headers.get("Range");
  if (!range || !/^bytes=\d+-\d*$/.test(range)) return fetch(request);
  const match = range.match(/^bytes=(\d+)-(\d*)$/);
  const start = Number(match[1]);
  const requestedEnd = match[2] ? Number(match[2]) : null;
  const url = request.url;
  try {
    const records = await getRanges(url);
    const contentType = records[0]?.contentType || "application/octet-stream";
    const hit = cachedResponse(records, start, requestedEnd, contentType);
    if (hit) return hit;
  } catch (error) {
    // Cache failures must never prevent the origin stream from working.
    console.warn("Stream cache read failed", error);
  }

  const response = await fetch(request);
  if (response.status === 206) {
    const contentRange = response.headers.get("Content-Range");
    const parsed = contentRange && contentRange.match(/^bytes (\d+)-(\d+)\/(\d+|\*)$/);
    if (parsed) {
      const cacheUrl = url;
      const cachePromise = response.clone().arrayBuffer().then(buffer => {
        const bytes = new Uint8Array(buffer);
        return saveRange(cacheUrl, Number(parsed[1]), Number(parsed[2]),
          parsed[3] === "*" ? null : Number(parsed[3]),
          response.headers.get("Content-Type"), bytes);
      }).catch(error => console.warn("Stream cache write failed", error));
      // Keep the response flowing while the browser stores a copy in IndexedDB.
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
  let finishCacheLifetime;
  const cacheLifetime = new Promise(resolve => {
    finishCacheLifetime = resolve;
  });
  // Register the lifetime extension synchronously during the fetch event.
  event.waitUntil(cacheLifetime);
  event.respondWith((async () => {
    let cacheStarted = false;
    try {
      const response = await handleRange(event.request, promise => {
        cacheStarted = true;
        promise.then(finishCacheLifetime, finishCacheLifetime);
      });
      if (!cacheStarted) finishCacheLifetime();
      return response;
    } catch (error) {
      finishCacheLifetime();
      throw error;
    }
  })());
});
