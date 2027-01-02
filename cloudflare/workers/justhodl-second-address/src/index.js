// justhodl-second-address: the site on 00s.co (Khalid, 2026-12-25: "Yes, use 00s.co").
//
// It asks justhodl.ai for everything, over the open web like any browser, and hands the answer back. So there is one set of
// pages, engines and data, and the sign-in lock (justhodl-door) decides here as it does there: this Worker carries the
// caller's own cookies and headers and adds nothing that would open a door.
//
//   www.00s.co/*        moves to 00s.co
//   /robots.txt         keeps search engines away, so they see the site once
//   /_two/shim.js       the script put first in every page (src/shim.js)
//   /_two/a/*           api.justhodl.ai, and /_two/e/<id>/* the few engines that answer pages of the first address only
//   /api/warehouse      the data file it names
//   everything else     the same path on justhodl.ai
import { SHIM } from './shim.js';

export const HOME = 'https://justhodl.ai', HERE = 'https://00s.co';
// Engines whose own setting names justhodl.ai as the only page that may read them (workflow "Second address", action cors).
export const ENGINES = ['c6bhlnugikpdjulunpf6qeu66q0ugtbg', 'ch5q2v5shekw5cxa5juzio2cd40gcasn', 'kzwn6o5kbm7kqdqoioiw32hd4m0rzzsr', 'zmwuxvqqwexxzzgrw7g2ayql6i0fqrpi', 'zsgb72zf4ayw6ajw7phbyq6wzq0haobh'];
const SCRIPT = SHIM.replace('__ENGINES__', ENGINES.join('|'));
const TAG = '-two1';
const FIRST = /^(?:https?:)?\/\/(?:www\.)?justhodl\.ai(?=[/?#]|$)/i;
const ROBOTS = '# The same site as justhodl.ai, on a second address.\nUser-agent: *\nDisallow: /\n';

const opensPage = (request) => (request.method === 'GET' || request.method === 'HEAD') &&
  (request.headers.get('Sec-Fetch-Mode') === 'navigate' || /text\/html/.test(request.headers.get('Accept') || ''));
const text = (body, type, cache) => new Response(body, { headers: { 'Content-Type': type + '; charset=utf-8', 'Cache-Control': cache, 'X-Robots-Tag': 'noindex, nofollow' } });
// A full address on justhodl.ai as the same place here; null for any other address.
export const here = (u) => (FIRST.test(u || '') ? String(u).replace(FIRST, '') || '/' : null);

// Where a path of ours leads. null: nowhere.
export function target(url) {
  // The chart asks here first on any address but justhodl.ai, where it goes to the data itself (jh-chart-engine.js).
  const file = url.pathname === '/api/warehouse' ? url.searchParams.get('file') || '' : '';
  if (/^[\w-][\w./-]*$/.test(file) && !file.includes('..')) return HOME + '/data/' + file;
  const m = /^\/_two\/(a|e)(\/.*)$/.exec(url.pathname);
  if (!m) return url.pathname.startsWith('/_two/') ? null : HOME + url.pathname + url.search;
  if (m[1] === 'a') return 'https://api.justhodl.ai' + m[2] + url.search;
  const e = /^\/([a-z0-9]{32})(\/.*)?$/.exec(m[2]);
  return e && ENGINES.includes(e[1]) ? `https://${e[1]}.lambda-url.us-east-1.on.aws${e[2] || '/'}${url.search}` : null;
}

// The page's own address as the caller sent it, said as the first address: the site's own rules know that one.
function sent(request, page) {
  const h = new Headers(request.headers);
  h.delete('Host');
  // A browser leaves Origin out when a page reads its own address; over there the same read says which page asked.
  const own = !h.get('Origin') && h.get('Sec-Fetch-Site') === 'same-origin' && new URL(request.url).pathname.startsWith('/_two/');
  if (h.get('Origin') === HERE || own) h.set('Origin', HOME);
  const ref = h.get('Referer');
  if (ref && ref.startsWith(HERE + '/')) h.set('Referer', HOME + ref.slice(HERE.length));
  if (page) {                                              // a copy kept from before a change of the script is not confirmed as current
    const asked = h.get('If-None-Match') || '';
    h.delete('If-Modified-Since');
    if (asked.includes(TAG)) h.set('If-None-Match', asked.split(TAG).join('')); else h.delete('If-None-Match');
  }
  return h;
}

export async function handle(request) {
  const url = new URL(request.url);
  if (url.hostname === 'www.00s.co' || url.protocol === 'http:') return Response.redirect(HERE + url.pathname + url.search, 301);
  if (url.pathname === '/robots.txt') return text(ROBOTS, 'text/plain', 'public, max-age=86400');
  if (url.pathname === '/_two/shim.js') return text(SCRIPT, 'text/javascript', 'no-cache');
  const to = target(url), page = opensPage(request) && !url.pathname.startsWith('/_two/');
  if (!to) return new Response('not found', { status: 404, headers: { 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex, nofollow' } });
  const init = { method: request.method, headers: sent(request, page), redirect: 'manual' };
  if (request.method !== 'GET' && request.method !== 'HEAD') { init.body = request.body; init.duplex = 'half'; }
  // no-store: nothing is kept on this side, so a copy never outlives a change or the lock over there.
  const r = await fetch(new Request(to, init), { cache: 'no-store' });
  if (r.webSocket) return r;
  const out = new Response(r.body, r), moved = here(r.headers.get('Location'));
  out.headers.set('X-Robots-Tag', 'noindex, nofollow');
  if (moved) out.headers.set('Location', moved);
  if (out.headers.get('Access-Control-Allow-Origin') === HOME) out.headers.set('Access-Control-Allow-Origin', HERE);
  const html = /text\/html/.test(r.headers.get('Content-Type') || '');
  if (!page || !(html || r.status === 304)) return out;
  const etag = r.headers.get('ETag');
  if (etag) out.headers.set('ETag', etag.replace(/"$/, TAG + '"'));
  out.headers.delete('Last-Modified');
  if (r.status === 304 || request.method === 'HEAD') return out;
  const move = (name) => ({ element(e) { const at = here(e.getAttribute(name)); if (at) e.setAttribute(name, at); } });
  return new HTMLRewriter()
    .on('head', { element(e) { e.prepend('<script src="/_two/shim.js"></script>', { html: true }); } })
    .on('a[href], area[href]', move('href'))
    .on('script[src], img[src], iframe[src], video[src], audio[src], source[src], embed[src]', move('src'))
    .on('form[action]', move('action'))
    .transform(out);
}

export default {
  async fetch(request) {
    try { return await handle(request); } catch (e) {
      console.error('second address', String(e && e.stack || e).slice(0, 400));
      return new Response('The site did not answer. Try again, or open https://justhodl.ai', { status: 502, headers: { 'Content-Type': 'text/plain; charset=utf-8', 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex, nofollow' } });
    }
  },
};
