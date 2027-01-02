// Reads. The page only ever asks its own address (/_jh/...); the shell carries the question out:
//   /_jh/s/<path>  justhodl.ai          /_jh/p/<path>  the data proxy          /_jh/b/<path>  the public bucket
// and adds the app's key and the owner's cookie, so the same reads work with the site's sign-in lock off or on.
// Answers are kept on the phone: with no signal the last copy is given, marked X-JH-Stale.
import { useEffect, useRef, useState } from 'preact/hooks';
import { note } from './trace.js';
import { mend } from './auth.js';

const mem = new Map();      // path -> { at, doc, p, stale }
export const online = { ok: true };
const quiet = (url, e, t0) => { if (!navigator.onLine) return; note('read', `${url.replace(/^\/_jh\//, '').split('&')[0].slice(0, 90)} ${e.status || e.name || ''} after ${Math.round((Date.now() - t0) / 1000)} s`); };

async function ask(url, ms = 15000, once = false) {
  const stop = new AbortController(), t = setTimeout(() => stop.abort(), ms), t0 = Date.now();
  try {
    const r = await fetch(url, { signal: stop.signal });
    if (r.status === 401 && !once && await mend()) { clearTimeout(t); return await ask(url, ms, true); }
    if (!r.ok) { const e = new Error('status ' + r.status); e.status = r.status; throw e; }
    const buf = await r.arrayBuffer(), b = new Uint8Array(buf, 0, Math.min(2, buf.byteLength));
    // some banked files are stored packed
    const text = b[0] === 31 && b[1] === 139 ? await new Response(new Blob([buf]).stream().pipeThrough(new DecompressionStream('gzip'))).text() : new TextDecoder().decode(buf);
    const doc = JSON.parse(text);
    return { doc, stale: r.headers.get('X-JH-Stale') === '1' };
  } catch (e) { if (!/_kept=1/.test(url)) quiet(url, e, t0); throw e; } finally { clearTimeout(t); }
}
// An engine's document, from the site first (smaller on the wire), then from the bucket.
export function doc(path, { ttl = 180000, kept = false } = {}) {
  const key = 'd:' + path, hit = mem.get(key), now = Date.now();
  if (hit && hit.doc !== undefined && now - hit.at < ttl) return Promise.resolve(hit.doc);
  if (kept) return hit && hit.doc !== undefined ? Promise.resolve(hit.doc) : ask(`/_jh/s/${path}?_kept=1`, 4000).then((r) => r.doc).catch(() => null);
  if (hit && hit.p) return hit.p;
  const p = ask('/_jh/s/' + path).catch((e) => ask('/_jh/b/' + path).catch(() => { throw e; })).then((r) => {
    mem.set(key, { at: Date.now(), doc: r.doc, stale: r.stale });
    online.ok = !r.stale;
    return r.doc;
  }, (e) => { mem.set(key, { at: 0, doc: hit && hit.doc }); if (hit && hit.doc !== undefined) return hit.doc; throw e; });
  mem.set(key, { ...(hit || { at: 0 }), p });
  if (mem.size > 260) for (const k of mem.keys()) { if (mem.size <= 200) break; if (!mem.get(k).p || mem.get(k).doc !== undefined) mem.delete(k); }
  return p;
}
export const docOrNull = (path, o) => doc(path, o).catch(() => null);

// A script of the site as text (the picture kit).
export const text = (path) => fetch('/_jh/s/' + path).then((r) => { if (!r.ok) throw new Error('status ' + r.status); return r.text(); });

// The data proxy: quotes, bars, series.
export function proxy(path, { ttl = 60000, ms } = {}) {
  const key = 'p:' + path, hit = mem.get(key), now = Date.now();
  if (hit && hit.doc !== undefined && now - hit.at < ttl) return Promise.resolve(hit.doc);
  if (hit && hit.p) return hit.p;
  const p = ask('/_jh/p/' + path, ms).then((r) => { mem.set(key, { at: Date.now(), doc: r.doc }); return r.doc; }, (e) => { if (hit && hit.doc !== undefined) { mem.set(key, { at: hit.at, doc: hit.doc }); return hit.doc; } mem.delete(key); throw e; });
  mem.set(key, { ...(hit || { at: 0 }), p });
  return p;
}
export const proxyOrNull = (path, o) => proxy(path, o).catch(() => null);

// The desktop app's readers ask by these two.
export const fetchDoc = (path) => docOrNull(path, { ttl: 600000 });
const PROXY = 'https://proxy';
export const deskProxy = PROXY;
export const fetchJson = (url) => proxy(String(url).slice(PROXY.length + 1), { ttl: 300000 });

// A document on screen: the copy kept on the phone at once, then the fresh one. every = ask again while the screen is up.
export function useDoc(path, { every = 0, ttl } = {}) {
  const [n, again] = useState(0), [s, set] = useState(() => { const h = path && mem.get('d:' + path); return { doc: (h && h.doc) || null, err: null, busy: true }; });
  const alive = useRef(true);
  useEffect(() => {
    alive.current = true;
    if (!path) return undefined;
    let fresh = false, slow = 0;
    if (!s.doc) doc(path, { kept: true }).then((d) => { if (alive.current && !fresh && d) set({ doc: d, err: null, busy: true }); });
    const go = () => { clearTimeout(slow); slow = setTimeout(() => { if (alive.current && !fresh) set((x) => (x.doc ? x : { ...x, err: new Error('slow'), busy: false })); }, 20000); return doc(path, { ttl }).then((d) => { fresh = true; if (alive.current) set({ doc: d, err: null, busy: false }); }, (e) => { if (alive.current) set((x) => ({ ...x, err: e, busy: false })); }); };
    go();
    const t = every ? setInterval(() => { if (!document.hidden) go(); }, every) : 0;
    const wake = () => { if (!document.hidden) go(); };
    document.addEventListener('visibilitychange', wake);
    return () => { alive.current = false; clearTimeout(slow); clearInterval(t); document.removeEventListener('visibilitychange', wake); };
  }, [path, n]);
  return [s.doc, { ...s, again: () => { set((x) => ({ ...x, err: null, busy: true })); again((k) => k + 1); } }];
}
export function useLoad(f, deps = []) {
  const [s, set] = useState({ v: null, err: null, busy: true });
  useEffect(() => {
    let on = true;
    set((x) => ({ ...x, busy: true, err: null }));
    Promise.resolve().then(f).then((v) => { if (on) set({ v, err: null, busy: false }); }, (err) => { if (on) set({ v: null, err, busy: false }); });
    return () => { on = false; };
  }, deps);
  return [s.v, s];
}
