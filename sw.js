// Keeps Feed the Village offline and updates whole versions without mixing old and new files.
// Never touches localStorage or IndexedDB (where the saved village lives).
// scripts/publish.sh stamps VERSION on every release so the browser sees a byte change and installs the new worker.
const VERSION = /*SW_VERSION*/'791dcdcaa-3c74e7ea'/*SW_VERSION*/;
const STAMPED = VERSION !== 'dev';
const SCOPE = new URL(self.registration.scope).pathname;
const SHELL_PREFIX = 'ftv-shell:' + SCOPE + ':';
const SHELL_CACHE = SHELL_PREFIX + VERSION;
const ASSET_CACHE = 'ftv-assets:' + SCOPE;
const HASHED = /-[0-9a-f]{8}\.\w+$/;
const LIVE_ONLY = new Set(['server.json', 'version.json', 'sw.js', 'healthz']);
const SHELL = [
  './',
  'index.html',
  'load.js',
  'app.json',
  'art/title.webp',
  'art/title_tall.webp',
  'art/paper.webp',
  'art/stroke.webp',
  'art/path.webp',
  'art/drake.webp',
  'art/one.webp',
  'art/two.webp',
  'art/meal.webp',
  'art/steam.webp',
  'art/fire.webp',
  'art/house.webp',
  'art/walk.webp',
  'art/shoot.webp',
  'art/arrow.webp',
  'art/target.webp',
  'art/thumb.webp',
  'art/stick.webp',
  'art/knob.webp',
  'art/keys.webp',
  'art/mouse.webp',
  'art/steps.webp',
  'art/icon-192.png',
  'art/icon-512.png',
];

/**
 * Is an older page kept here that cannot wake a new worker by itself? Pages from before the evening of 24 December 2026 have no hunt.renew():
 * they would play the old game alone for one more visit, because the server no longer speaks with them.
 */
async function helpless() {
  for (const name of await caches.keys()) {
    if (!name.startsWith(SHELL_PREFIX) || name === SHELL_CACHE) continue;
    const page = await (await caches.open(name)).match(new URL('./', self.registration.scope).href);
    if (page && !(await page.text()).includes('renew()')) return true;
  }
  return false;
}

// Downloads that run through this worker. The browser lets a newer worker take over only when nothing runs through the old one any more, so a page that
// goes to the newer version has them stopped first (message STOP, with the milliseconds for which none may begin either).
const running = new Set();
let shut = 0;

// Tracks which hashed files each open window belongs to so a newer tab never deletes packs an older tab still needs.
const activeBuilds = new Map();

self.addEventListener('install', e => {
  if (!STAMPED) {
    self.skipWaiting();
    return;
  }
  // Precache the small shell atomically and wait so an open game is never interrupted mid-hunt.
  e.waitUntil((async () => {
    const box = await caches.open(SHELL_CACHE);
    const base = self.registration.scope;
    await Promise.all(SHELL.map(async rel => {
      const url = new URL(rel, base).href;
      const res = await fetch(new Request(url, { cache: 'reload' }));
      if (!res.ok) throw new Error(`Shell precache failed (${res.status}): ${rel}`);
      await box.put(url, res);
    }));
    if (await helpless()) await self.skipWaiting();
  })());
});

self.addEventListener('activate', e => {
  e.waitUntil((async () => {
    const show = await helpless();
    // Drop only this scope's old shell caches (and legacy 'fallow'); never touch other previews or saved data.
    for (const name of await caches.keys()) {
      if ((name.startsWith(SHELL_PREFIX) && name !== SHELL_CACHE) || name === 'fallow') {
        await caches.delete(name);
      }
    }
    await self.clients.claim();
    if (show) for (const w of await self.clients.matchAll({ type: 'window' })) w.navigate?.(w.url).catch(() => {});
  })());
});

self.addEventListener('fetch', e => {
  const url = new URL(e.request.url);
  if (e.request.method !== 'GET' || url.origin !== location.origin || e.request.headers.has('range')) return;
  const tail = url.pathname.split('/').pop() || '';
  if (tail === 'ws' || LIVE_ONLY.has(tail)) return;
  // An older version (/v/ID/) and a preview have a page and a worker of their own.
  if (url.pathname.startsWith(SCOPE + 'v/') || url.pathname.startsWith(SCOPE + 'preview/')) return;

  // Content-hashed wasm/js/pack files are immutable: cache-first forever across code-only updates.
  if (HASHED.test(url.pathname)) {
    const key = url.origin + url.pathname;
    e.respondWith((async () => {
      const box = await caches.open(ASSET_CACHE);
      const hit = await box.match(key);
      if (hit) return hit;
      if (Date.now() < shut) return Response.error();
      const stop = new AbortController(), over = () => running.delete(stop);
      running.add(stop);
      try {
        const res = await fetch(e.request, { signal: AbortSignal.any?.([e.request.signal, stop.signal]) || stop.signal });
        if (res.ok && res.type === 'basic') e.waitUntil(box.put(key, res.clone()).catch(() => {}).finally(over));
        else over();
        return res;
      } catch (err) { over(); throw err; }
    })());
    return;
  }

  // Shell & unhashed files: stamped releases serve atomically from SHELL_CACHE; dev stays network-first.
  const isNav = e.request.mode === 'navigate';
  const key = isNav ? new URL('./', self.registration.scope).href : url.origin + url.pathname;
  e.respondWith((async () => {
    const box = await caches.open(SHELL_CACHE);
    if (STAMPED) {
      const hit = await box.match(key);
      if (hit) return hit;
    }
    try {
      const res = await fetch(e.request);
      if (res.ok && res.type === 'basic') e.waitUntil(box.put(key, res.clone()).catch(() => {}));
      return res;
    } catch (err) {
      const old = await box.match(key);
      if (old) return old;
      throw err;
    }
  })());
});

self.addEventListener('message', e => {
  const data = e.data;
  if (!data || typeof data !== 'object') return;
  if (data.type === 'SKIP_WAITING') {
    e.waitUntil(self.skipWaiting());
    return;
  }
  if (data.type === 'STOP') {
    shut = Date.now() + data.ms;
    for (const stop of running) stop.abort();
    running.clear();
    return;
  }
  if ((data.type === 'MANIFEST' || !data.type) && Array.isArray(data.files)) {
    const sourceId = e.source?.id || 'default';
    activeBuilds.set(sourceId, new Set(data.files));
    e.waitUntil((async () => {
      const windows = await self.clients.matchAll({ type: 'window' });
      const liveIds = new Set(windows.map(w => w.id));
      for (const id of activeBuilds.keys()) {
        if (id !== 'default' && !liveIds.has(id)) activeBuilds.delete(id);
      }
      // Only prune once every live window has reported its manifest (guards against SW sleep forgetting an older tab).
      if (windows.length > 1 && !windows.every(w => activeBuilds.has(w.id))) return;
      const keep = new Set();
      for (const set of activeBuilds.values()) for (const f of set) keep.add(f);
      const box = await caches.open(ASSET_CACHE);
      for (const req of await box.keys()) {
        if (HASHED.test(new URL(req.url).pathname) && !keep.has(req.url)) await box.delete(req);
      }
    })());
  }
});
