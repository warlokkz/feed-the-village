// The heavy part of getting the game here: fetching, counting, unpacking, compiling. The page (index.html) starts this file as a worker, so that its own
// thread is free for a finger the whole time. Where no worker may start, the page takes the same file as a script and calls `loader` itself; then the
// work is done in small slices. Nothing is remembered here: the page says what it wants, one job at a time, and asks again when something went wrong.
//   page to worker    { id, job: 'code' | 'pack' | 'card', url, zst, head, keep, only }   head, keep: see `stitched`; only: this one file out of a pack
//   worker to page    { id, size } bytes there will be · { id, less } only so many of them, the rest is here · { id, got } bytes so far · { id, work } milliseconds that unpacking took
//                     { id, file, data } one file out of a pack
//                     { id, done } what came of it · { id, error: { message, status, way } } way: this browser cannot do it like that, take the second way
//                     { ping: 1 } is anybody there? The page answers { pong: 1 }
(scope => {
  'use strict';
  const alone = typeof document === 'undefined';   // in a worker, where nobody waits
  const wrong = (message, status = 0) => Object.assign(new Error(message), { status });
  /** On the page's own thread a finger gets its turn after every few milliseconds of work, in a worker the next job: it asks for its file while this one is still unpacked. */
  let since = 0;
  const breathe = () => performance.now() - since < (alone ? 40 : 12) ? null : new Promise(f => setTimeout(() => { since = performance.now(); f(); }));

  /** Resolves when the page's own thread has a moment. Safari fetches for a worker on that thread, so while the engine starts nothing can come. */
  const asked = [], awake = () => alone ? new Promise(f => { asked.push(f); scope.postMessage({ ping: 1 }); }) : Promise.resolve();
  /** Waits for an answer or the next piece. A phone that changes from one network to another can leave a download hanging without a word, so silence counts as broken. */
  const SILENCE = 20000;
  async function alive(next, stop) {
    let clock, over = false;
    const quiet = ms => new Promise(f => { clock = setTimeout(f, ms); });
    const silence = quiet(SILENCE).then(awake).then(() => over || quiet(SILENCE / 5)).then(() => { if (!over) { stop(); throw wrong('The download stands still'); } });
    try { return await Promise.race([next, silence]); } finally { over = true; clearTimeout(clock); }
  }
  /**
   * How often a file has failed. The first time the browser may take it up where it broke off, after that all of it comes anew. And whatever lies on this device damaged or only by half
   * is thrown away (`weed`), else it would come from there again and again. A pack's name says what it holds; `rotten` is a program that could not be unpacked. A good file stays, whatever happens.
   */
  const failed = new Map(), rotten = new Set();
  async function weed(url) {
    failed.set(url, (failed.get(url) || 0) + 1);
    const says = /(?:packs\/.*|\/zst)-([0-9a-f]{8})\.\w+$/.exec(url)?.[1];
    for (const n of await caches.keys()) if (n.startsWith('ftv-assets:')) {
      const box = await caches.open(n), all = await (await box.match(url))?.arrayBuffer();
      if (all && (says ? Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', all), 0, 4), b => b.toString(16).padStart(2, '0')).join('') !== says : rotten.has(url))) await box.delete(url);
    }
  }
  /** Asks for a file; only an answer that brings it counts. */
  async function get(url) {
    const cut = new AbortController(), r = await alive(fetch(url, { signal: cut.signal, cache: failed.get(url) > 1 ? 'reload' : 'default' }), () => cut.abort());
    if (!r.ok) throw wrong(`Download failed (${r.status}): ${url}`, r.status);
    return r;
  }

  /** A file as a stream, counted for the page, unpacked if it was packed. */
  async function stream({ url, zst, only }, tell) {
    // Reopen the exact hashed pack from disk even if this worker no longer
    // has a service worker controller. Fall back to fetch after eviction.
    const cached = only && await self.caches?.match(url).catch(() => null);
    const r = cached?.ok && cached.body ? cached : await get(url);
    tell({ size: +r.headers.get('content-length') || 0, got: 0 });
    const reader = r.body.getReader(), read = () => alive(reader.read(), () => reader.cancel().catch(() => {})), first = await read();
    let got = 0, said = 0;
    // Pieces arrive by the hundred, and the page looks at them once per picture at most.
    const count = (n, last) => { got += n; const now = performance.now(); if (last || now - said > 60) { said = now; tell({ got }); } };
    if (first.value) count(first.value.length);
    const body = new ReadableStream({
      start(c) { if (first.value) c.enqueue(first.value); if (first.done) c.close(); },
      async pull(c) {
        await breathe();
        const { done, value } = await read();
        if (done) { count(0, true); return c.close(); }
        count(value.length); c.enqueue(value);
      },
      cancel(why) { return reader.cancel(why); },
    });
    const [a, b] = first.value || [];
    return a === 0x1f && b === 0x8b ? body.pipeThrough(new DecompressionStream('gzip')) : a === 0x28 && b === 0xb5 ? unzstd(body, zst, tell, message => { rotten.add(url); return wrong(message); }) : body;
  }

  /** The code comes as zstd, a third smaller than gzip. No browser unpacks that for a page, so a small tool of ours does, see web/zst. */
  let tool = null;
  const fetchTool = url => tool ??= get(url).then(r => r.arrayBuffer()).catch(e => { tool = null; throw e; });
  async function unzstd(body, url, tell, bad) {
    const { instance: { exports: z } } = await WebAssembly.instantiate(await fetchTool(url)), reader = body.getReader();
    let left = null, work = 0;   // Packed bytes that have not been handed over yet.
    return new ReadableStream({
      async pull(c) {
        for (;;) {
          await breathe();
          const t = performance.now(), n = z.run(); work += performance.now() - t;
          if (n > 0) return c.enqueue(new Uint8Array(z.memory.buffer, z.out(), n).slice());
          if (n < 0) return c.error(bad('The download is damaged'));
          if (!left?.length) {
            const { done, value } = await reader.read();
            if (done) { tell({ work }); return z.done() ? c.close() : c.error(bad('The download ended early')); }
            left = value;
          }
          const some = left.subarray(0, 131072), to = z.place(some.length);
          new Uint8Array(z.memory.buffer).set(some, to);
          left = left.subarray(some.length);
        }
      },
      cancel(why) { return reader.cancel(why); },
    });
  }

  /** What the gzip header of a pack says about its pieces (web/bundle.mjs): where each lies and what it holds, the last bytes of the pack, and its whole length. Null: it says nothing. */
  function table(b) {
    const v = new DataView(b.buffer, b.byteOffset, b.byteLength), n = b.length > 24 && v.getUint32(0) === 0x1f8b0804 && v.getUint16(12) === 0x4656 ? v.getUint16(14, true) : 0, pieces = [];
    if (!n || b.length < 16 + n) return null;
    let at = 16 + n;
    for (let i = 16; i < 8 + n; i += 8) { const bytes = v.getUint32(i, true), sum = v.getUint32(i + 4, true); pieces.push({ at, bytes, sum, key: `${bytes} ${sum}` }); at += bytes; }
    return { pieces, end: Uint8Array.of(3, 0, ...b.subarray(8 + n, 16 + n)), size: at + 10 };
  }
  /** What older versions of this pack that lie on this device are made of: key -> Blob. web/sw.js names the boxes; a page of an older version (/v/ID/) has one of its own. */
  async function older(url) {
    const pieces = new Map(), name = url => /([^/]+)-\w+\.bin$/.exec(url)?.[1];
    for (const n of await caches.keys()) if (n.startsWith('ftv-assets:')) {
      const box = await caches.open(n);
      for (const q of await box.keys()) if (name(q.url) === name(url)) {
        const all = await (await box.match(q))?.blob();
        for (const p of all && table(new Uint8Array(await all.slice(0, 65551).arrayBuffer()))?.pieces || []) pieces.set(p.key, all.slice(p.at, p.at + p.bytes));
      }
    }
    return pieces;
  }
  /**
   * After an update most of a new pack lies here already, in the one of the version before. So it is put together out of pieces of that and of the few that are fetched by "Range",
   * byte for byte as it lies on the server, and kept in `keep`, the box of this page's web/sw.js, like any other. `head`: so many bytes at its beginning hold the table and the list.
   * Every piece is held against its sum before anybody gets to see it. Whatever does not fit, the pack comes whole, as it does for somebody who is here for the first time: at once when
   * nothing is out yet (then this gives null), else with the next try, because what went wrong once is not put together again.
   */
  const spoilt = new Set(), GAP = 16384, STEP = 262144; let parts = true;   // false: this host only sends whole files
  async function stitched({ url, head, keep }, tell) {
    if (!head || !parts || spoilt.has(url) || await caches.has(keep) && await (await caches.open(keep)).match(url)) return null;
    const old = await older(url), cut = new AbortController(), stop = () => cut.abort(); let got = 0, said = 0;
    if (!old.size) return null;
    const bit = async (from, to) => {
      // Not a word of it goes into the browser's own store: from there a bad piece would come back in the whole file.
      const r = await alive(fetch(url, { headers: { range: `bytes=${from}-${to - 1}` }, cache: 'no-store', signal: cut.signal }), stop);
      if (r.status !== 206) { parts &&= r.status !== 200; throw wrong(`This host sends no pieces (${r.status})`); }
      const out = new Uint8Array(to - from), reader = r.body.getReader();
      for (let n = 0; ;) {
        const { done, value } = await alive(reader.read(), stop);
        if (done && n === out.length) return out;
        if (done || n + value.length > out.length) throw wrong('A piece does not have the length that was asked for');
        out.set(value, n); n += value.length; got += value.length;
        const now = performance.now(); if (now - said > 60 || n === out.length) { said = now; tell({ got }); }
      }
    };
    const top = await bit(0, head).catch(e => { stop(); throw e; }), it = table(top), [list, ...pieces] = it?.pieces || [];
    if (list?.at + list?.bytes !== head) return null;
    // What is missing is asked for with as few questions as possible: a short stretch between two of them that is here already comes along.
    const asks = [];
    for (const p of pieces) if (!old.has(p.key)) { const q = asks.at(-1); if (q && p.at - q.to < GAP) q.to = p.at + p.bytes; else asks.push({ from: p.at, to: p.at + p.bytes }); }
    const less = asks.reduce((a, q) => a + q.to - q.from, head);
    if (less > it.size * .8) return null;
    tell({ less, got });
    for (const q of asks) { q.data = new Promise((ok, no) => { q.ok = ok; q.no = no; }); q.data.catch(() => {}); }
    // Three questions at a time, in the order in which the answers are needed. When one fails, all do.
    const left = [...asks], fetching = async () => { for (let q; q = left.shift();) try { q.ok(await bit(q.from, q.to)); } catch (e) { q.no(e); left.splice(0).forEach(o => o.no(e)); stop(); } };
    fetching(); fetching(); fetching();
    const whole = [top]; let rest = top, over = false;
    const next = async () => {
      const p = pieces.shift(), q = p && asks.find(q => p.at >= q.from && p.at < q.to);
      if (!p) { over = true; whole.push(it.end); return it.end; }
      const part = q ? (await q.data).subarray(p.at - q.from, p.at - q.from + p.bytes) : old.get(p.key), data = q ? part : new Uint8Array(await part.arrayBuffer());
      if (data.length !== p.bytes || new DataView(await crypto.subtle.digest('SHA-256', data)).getUint32(0, true) !== p.sum) throw wrong('A piece does not hold what it should');
      whole.push(part); return data;
    };
    const body = new ReadableStream({
      async pull(c) {
        try {
          await breathe();
          while (!rest.length) { if (over) return c.close(); rest = await next(); }
          c.enqueue(rest.subarray(0, STEP)); rest = rest.subarray(STEP);
        } catch (e) { stop(); throw e; }
      },
      cancel: stop,
    });
    return { body: body.pipeThrough(new DecompressionStream('gzip')), async kept() {
      const all = new Blob(whole);
      if (all.size === it.size && await caches.has(keep)) await (await caches.open(keep)).put(url, new Response(all, { headers: { 'content-type': 'application/octet-stream', 'content-length': `${all.size}` } }));
    } };
  }

  /** Reads a pack from its beginning to its end, see web/bundle.mjs, or as far as the one file that is wanted. */
  async function unpack(body, tell, only) {
    const reader = body.getReader(), chunks = [];
    // A cached pack may be reopened for one model. Discard preceding bytes as
    // they arrive, without allocating a second copy of every skipped mesh.
    const take = async (n, keep = true) => {
      const out = keep ? new Uint8Array(n) : null;
      for (let at = 0; at < n;) {
        if (!chunks.length) {
          const { done, value } = await reader.read();
          if (done) throw wrong('The download ended early');
          // A cached response may inflate much more than the requested icon.
          if (only) only.inflated = (only.inflated || 0) + value.byteLength;
          chunks.push(value);
        }
        const c = chunks[0], part = c.subarray(0, n - at);
        out?.set(part, at); at += part.length;
        if (part.length === c.length) chunks.shift(); else chunks[0] = c.subarray(part.length);
      }
      return out;
    };
    const length = new DataView((await take(4)).buffer).getUint32(0, true);
    const setups = [];
    for (const [file, bytes, start, index, setup] of JSON.parse(new TextDecoder().decode(await take(length)))) {
      if (setup) setups[index] = Uint8Array.from(atob(setup), c => c.charCodeAt(0));
      const data = await take(bytes, !only || only.has(file));
      if (data) {
        const parts = start === undefined ? [data] : [data.subarray(0, start), setups[index], data.subarray(start)];
        tell({ file, data: new Blob(parts) });
      }
      if (only?.delete(file) && !only.size) return reader.cancel();
      await breathe();
    }
    // To the very end, so that the last bytes are counted too, and gzip has held its sum against all of it.
    while (!(await reader.read()).done);
  }

  const jobs = {
    /** The program, compiled while it is still arriving. */
    async code(ask, tell) {
      if (ask.zst) fetchTool(ask.zst).catch(() => {});
      const code = new Response(await stream(ask, tell), { headers: { 'content-type': 'application/wasm' } });
      return WebAssembly.compileStreaming ? WebAssembly.compileStreaming(code) : WebAssembly.compile(await code.arrayBuffer());
    },
    /** A pack: each file is handed out as soon as it is there. */
    async pack(ask, tell) {
      const patch = await stitched(ask, tell).catch(() => null);
      try { await unpack(patch ? patch.body : await stream(ask, tell), tell, ask.only); } catch (e) { if (patch) spoilt.add(ask.url); throw e; }
      // When there is no room for it on the device it is fetched again next time.
      await patch?.kept().catch(() => {});
      if (ask.only) return { inflated: ask.only.inflated || 0 };
    },
    /** Which packed textures the graphics card draws, asked on a canvas that nobody sees: on the page the same question holds everything up. */
    async card() {
      const gl = new OffscreenCanvas(1, 1).getContext('webgl2', { antialias: false }), has = n => !!gl.getExtension(n);
      if (!gl) throw wrong('No WebGL 2 in a worker');
      // The engine only believes in the computer kind when all four are there.
      const can = { astc: has('WEBGL_compressed_texture_astc'), bc: ['WEBGL_compressed_texture_s3tc', 'WEBGL_compressed_texture_s3tc_srgb', 'EXT_texture_compression_rgtc', 'EXT_texture_compression_bptc'].every(has) };
      gl.getExtension('WEBGL_lose_context')?.loseContext();
      return can;
    },
  };
  // Returning to a menu can ask for dozens of pictures in the same compressed
  // pack. Share one reader per URL. Files arriving during a pass go in the next
  // pass, so a late request for an earlier file cannot be lost.
  const restores = new Map();
  async function loader(ask, tell) {
    if (ask.job !== 'pack' || !ask.only) return run(ask, tell);
    const waiting = restores.get(ask.url);
    const request = { file: ask.only, tell };
    if (waiting) { waiting.push(request); return; }
    const line = [request];
    restores.set(ask.url, line);
    try {
      while (line.length) {
        // Collect the requests posted together before opening the cache.
        await new Promise(f => setTimeout(f, 0));
        const batch = line.splice(0), only = new Set(batch.map(r => r.file));
        await run({ ...ask, only }, m => {
          if (m.file) {
            for (const r of batch) if (r.file === m.file) r.tell(m);
          } else if ('done' in m || m.error) {
            for (const r of batch) r.tell(m);
          }
        });
      }
    } finally { restores.delete(ask.url); }
  }
  /** Does one job; `tell` hears everything about it. */
  async function run(ask, tell) {
    try { tell({ done: await jobs[ask.job](ask, tell) }); } catch (e) {
      tool = null;
      for (const url of [ask.url, ask.zst]) if (url) await weed(url).catch(() => {});
      tell({ error: { message: String(e?.message || e), status: e?.status || 0, way: alone && e?.name === 'DataCloneError' } });
    }
  }
  if (!alone) { scope.loader = loader; return; }
  scope.onmessage = e => e.data.pong ? asked.splice(0).forEach(f => f()) : loader(e.data, m => scope.postMessage({ id: e.data.id, ...m }));
  scope.postMessage({ hello: 1 });
})(self);
