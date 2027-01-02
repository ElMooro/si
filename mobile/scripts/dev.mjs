// The screens in a plain browser, for work and for the tests: serves mobile/dist and carries /_jh/... out exactly as the
// phone's shell does (android/.../Reads.java). With JH_COOKIE + JH_APP it reads as the signed-in owner's app, through the door.
//   JH_FLOOR=http://127.0.0.1:8899/  the feed's engine on this machine (aws/lambdas/justhodl-community/tests/serve.py)
//   JH_PEOPLE=1                      sign-in service played here: ana@…, password "test-pass"; owner@… is the owner
import http from 'node:http';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const DIST = process.env.JH_DIST || path.join(path.dirname(fileURLToPath(import.meta.url)), '..', 'dist'), PORT = +(process.env.PORT || 8866);
const { JH_COOKIE: COOKIE, JH_APP: APP, JH_REHEARSE: REH, JH_FLOOR: FLOOR, JH_PEOPLE: PEOPLE, JH_LINK: LINK } = process.env;
const SITE = 'https://justhodl.ai', TO = COOKIE ? { s: SITE + '/', p: SITE + '/_door/p/', b: SITE + '/_door/b/' } : { s: SITE + '/', p: 'https://justhodl-data-proxy.raafouis.workers.dev/', b: 'https://justhodl-dashboard-live.s3.amazonaws.com/' };
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.woff2': 'font/woff2', '.json': 'application/json' };
const asApp = (url) => (url.startsWith(SITE + '/') ? { ...(APP ? { 'X-JH-App': APP } : {}), ...(COOKIE ? { Cookie: '__Secure-jh_door=' + COOKIE } : {}), ...(REH ? { 'X-JH-Rehearse': REH } : {}) } : {});
const seen = new Map();
export const log = { asked: 0, bad: [] };

async function carry(url) {
  const hit = seen.get(url); if (hit && Date.now() - hit.at < 60000) return hit.r;
  const r = (async () => { const a = await fetch(url, { headers: { 'User-Agent': 'JustHodl phone app (check)', ...asApp(url) }, signal: AbortSignal.timeout(45000), redirect: 'manual' }); return { status: a.status, type: a.headers.get('content-type') || '', body: Buffer.from(await a.arrayBuffer()) }; })();
  seen.set(url, { at: Date.now(), r }); r.catch(() => seen.delete(url));
  const a = await r; log.asked++; if (a.status !== 200) { log.bad.push(a.status + ' ' + url.slice(0, 160)); seen.delete(url); } return a;
}
const fill = (i, d, s, q, p) => ({ i, d, s, q, p, f: 0 }), book = { version: 3, n: 9, trades: [
  { id: 't_1', ticker: 'NVDA', kind: 'stock', direction: 'LONG', status: 'OPEN', thesis: 'A made-up trade of the test.', stop: 90, target: 250, fills: [fill('a', '2025-04-08', 'B', 10, 97)] },
  { id: 't_2', ticker: 'BTC', kind: 'coin', direction: 'LONG', status: 'OPEN', fills: [fill('a', '2026-03-02', 'B', 0.05, 68000)] },
  { id: 't_3', ticker: 'TSLA', kind: 'stock', direction: 'SHORT', status: 'CLOSED', fills: [fill('a', '2026-01-12', 'S', 5, 440), fill('b', '2026-02-20', 'B', 5, 410)] },
  { id: 't_4', ticker: 'PLTR', kind: 'stock', direction: 'LONG', status: 'CLOSED', fills: [fill('a', '2025-11-03', 'B', 20, 205), fill('b', '2025-12-02', 'S', 20, 168)] }] };
// The sign-in service of the tests: a token says who it is.
function people(q) {
  const u = new URL(q.url), b = JSON.parse(q.body || '{}'), ok = (who) => ({ status: 200, body: JSON.stringify({ access_token: 'tok-' + who, refresh_token: 'ref-' + who, expires_in: 3600, user: { id: 'u-' + who, email: who + '@example.com' } }) });
  if (u.pathname === '/_door/session') return { status: b.access_token === 'tok-owner' ? 200 : 403, body: '{}' };
  // JH_LINK=here|far: his computer asks to be allowed (ui/src/computer.jsx), on this network or on another one
  if (LINK && u.pathname === '/_door/link/waiting') return { status: 200, body: JSON.stringify({ asks: [{ id: 'a'.repeat(16), name: 'HP-LAPTOP', at: Date.now(), ...(LINK === 'here' ? { number: '482913' } : {}) }] }) };
  if (LINK && u.pathname === '/_door/link/answer') return b.id || b.number === '482913' ? { status: 200, body: '{"ok":true}' } : { status: 404, body: '{}' };
  if (u.pathname === '/_door/out' || u.pathname.endsWith('/logout')) return { status: 200, body: '{}' };
  // his trading journal: made-up trades, kept as long as this server runs
  if (u.pathname.startsWith('/_door/p/owner-api/trades')) {
    if (!/^Bearer tok-owner$/.test((q.headers || {}).Authorization || '')) return { status: 401, body: '{"err":"personal account sign-in required"}' };
    if (b.apply) {
      if (b.apply.base !== book.version || !book.turned) { book.turned = true; book.version++; return { status: 409, body: '{"err":"changed elsewhere"}' }; }      // the first save meets a journal changed on another screen
      for (const t of b.apply.put || []) { t.id = t.id || 't_' + ++book.n; const in_ = t.direction === 'SHORT' ? 'S' : 'B', held = t.fills.reduce((a, f) => a + (f.s === in_ ? f.q : -f.q), 0); t.status = held > 1e-9 ? 'OPEN' : 'CLOSED'; book.trades = [...book.trades.filter((x) => x.id !== t.id), t]; }
      book.trades = book.trades.filter((x) => !(b.apply.drop || []).includes(x.id)); book.version++;
    }
    return { status: 200, body: JSON.stringify({ trades: { version: book.version, trades: book.trades }, test: {} }) };
  }
  const g = u.searchParams.get('grant_type');
  if (g === 'password') return b.password === 'test-pass' ? ok(b.email.split('@')[0]) : { status: 400, body: '{"error":"invalid_grant"}' };
  if (g === 'refresh_token') return ok(String(b.refresh_token).slice(4));
  if (u.pathname.endsWith('/signup')) return b.email.startsWith('mail') ? { status: 200, body: '{"id":"x"}' } : ok(b.email.split('@')[0]);
  return { status: 404, body: '{}' };
}
export const server = http.createServer(async (q, s) => {
  const send = (status, type, body) => { s.writeHead(status, { 'Content-Type': type, 'Cache-Control': 'no-store' }); s.end(body); };
  try {
    const u = new URL(q.url, 'http://x');
    if (u.pathname === '/_jh/x' && q.method === 'POST') {
      let raw = ''; for await (const c of q) raw += c;
      const a = JSON.parse(raw);
      if (PEOPLE && /supabase\.co|\/_door\//.test(a.url)) { const r = people(a); return send(200, 'application/json', JSON.stringify(r)); }
      const url = a.url === 'floor:' ? FLOOR : a.url;
      const r = await fetch(url, { method: a.method, headers: { ...a.headers, ...asApp(url) }, ...(a.method === 'GET' ? {} : { body: a.body }), signal: AbortSignal.timeout(45000) });
      return send(200, 'application/json', JSON.stringify({ status: r.status, body: await r.text() }));
    }
    const m = /^\/_jh\/([spb])\/(.*)$/.exec(u.pathname);
    if (m) {
      if (u.searchParams.has('_kept')) return send(404, 'text/plain', '');
      const r = await carry(TO[m[1]] + m[2] + u.search);
      return send(r.status, r.type, r.body);
    }
    if (u.pathname === '/_log') return send(200, 'application/json', JSON.stringify(log));
    const f = path.join(DIST, path.normalize(u.pathname === '/' ? '/index.html' : u.pathname));
    if (!f.startsWith(DIST)) return send(403, 'text/plain', '');
    return send(200, TYPES[path.extname(f)] || 'application/octet-stream', await readFile(f));
  } catch (e) { return send(e.code === 'ENOENT' ? 404 : 502, 'text/plain', String(e.message)); }
});
if (process.argv[1] === fileURLToPath(import.meta.url)) server.listen(PORT, '127.0.0.1', () => console.log('http://127.0.0.1:' + PORT));
