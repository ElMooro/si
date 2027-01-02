// The site's picture kit inside the app: its scripts are read from the site, so a picture improved there is improved here the same day.
import { proxyOrNull, docOrNull, text } from './net.js';
import { bundle, obs } from './pics.js';

let kit = null; const files = new Map();
const run = (code) => new Promise((ok, no) => { const u = URL.createObjectURL(new Blob([code], { type: 'text/javascript' })), s = document.createElement('script'); s.src = u; s.onload = () => { URL.revokeObjectURL(u); s.remove(); ok(); }; s.onerror = () => { s.remove(); no(new Error('not read')); }; document.head.appendChild(s); });
const file = (path) => { if (!files.has(path)) { const p = text(path).then(run); files.set(path, p); p.catch(() => files.delete(path)); } return files.get(path); };
let src = null;
const ready = () => (kit ||= text('jh-engine-view.js').then((s) => { src = s; return run(s); }).then(() => window.JHEngineView).catch((e) => { kit = null; throw e; }));
const read = (k) => (k.startsWith('YF:') ? proxyOrNull(`yf-ohlc?symbol=${encodeURIComponent(k.slice(3))}&range=max&interval=1mo&nowarehouse=1`, { ttl: 1800000 }).then((d) => (d ? obs(d) : null)) : k.startsWith('FRED:') ? proxyOrNull(`series?id=${encodeURIComponent(k)}`, { ttl: 1800000 }).then((d) => (d ? obs(d) : null)) : docOrNull(k, { ttl: 600000 }));
// { K, v } = the kit and what to draw; null when the engine has nothing to show today.
export async function picture(page) {
  const K = await ready(), name = page + '.html', f = bundle(src, K.PAGES[name]); if (!f) return null;
  if (!K.VIEWS[name]) await file(f); const spec = K.VIEWS[name]; if (!spec) return null;
  const L = await Promise.all(spec.docs.map(read)), d = {}; spec.docs.forEach((k, i) => { d[k] = L[i]; });
  if (spec.docs.length && L.every((x) => x == null)) throw new Error('no answer');
  const v = K.clean(spec.view.apply(null, [...L, d])); return v ? { K, v } : null;
}
