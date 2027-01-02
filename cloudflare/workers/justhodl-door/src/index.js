// justhodl-door: the sign-in in front of every page of justhodl.ai (Khalid, 2026-12-23: "Yes, add a sign-in").
//
// Khalid, 2026-12-23: "nothing should show up on the website. You can only see the syetem in the desktop app".
//
// Off: hands every request to the site exactly as it came. On: a browser gets an empty page, whatever it asks for. The
// desktop app (it sends a key of its own, X-JH-App) gets the sign-in page until its owner has signed in; then the page, with one script put
// first in its head (src/shim.js) that sends the page's own data calls through here.
//
// Ways in, all ending in the same cookie (180 days, renewed as the site is used):
//   POST /_door/session     a sign-in held at the sign-in service (Google, e-mail and password, e-mailed link): checked
//                           there, and accepted only for the owner's own confirmed account
//   POST /_door/code/send   a one-time code e-mailed to the owner by AWS - needs nothing from the sign-in service, so the
//   POST /_door/code/check  site opens even when that service is paused or down
// Way out: POST /_door/out. Off switch: .github/workflows/site-door.yml, or KV door:mode = off.
import { COOKIE, ENGINES, appOf, cookieOf, doorKeys, doorState, known, mint, modeFor, noteSecond, refusal, sign, openBucket } from './door-pass.js';
import { SHIM } from './shim.js';
import { DOOR_JS, PAGE } from './page.js';
import { LINK_PAGE, link } from './link.js';
import { names } from './names.js';

const SITE = 'https://justhodl.ai';
const BUCKET = 'https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com';
const DAYS = 180, RENEW_AFTER_S = 7 * 86400;
// What the sign-in page itself needs. Nothing here holds data.
const PUBLIC = new Set(['/auth-config.js', '/jh-landing.js', '/jh-landing.css', '/favicon.ico', '/robots.txt']);
// The phone's sign-in comes back in the phone's own browser, which holds no app key. This one page holds no data: it hands the
// one-time code to the app and closes.
const WAY_BACK = '/app-return.html';
const TAG = '-door1', KIND = '__Secure-jh_kind';

const json = (obj, status = 200, headers = {}) => new Response(JSON.stringify(obj), { status, headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', ...headers } });
const script = (text) => new Response(text, { headers: { 'Content-Type': 'text/javascript; charset=utf-8', 'Cache-Control': 'no-cache', 'X-Robots-Tag': 'noindex' } });
const setCookie = (value, seconds) => `${COOKIE}=${value}; Path=/; Max-Age=${seconds}; Secure; HttpOnly; SameSite=Lax`;
// A page opened through the site's own service worker arrives as a plain read (Sec-Fetch-Mode same-origin), so what it
// accepts counts too.
const opensPage = (request) => (request.method === 'GET' || request.method === 'HEAD') &&
  (request.headers.get('Sec-Fetch-Mode') === 'navigate' || /text\/html/.test(request.headers.get('Accept') || ''));

// What the website is to everybody outside the app: nothing.
const NOTHING = '<!DOCTYPE html><html lang="en"><head><meta charset="utf-8"><meta name="robots" content="noindex,nofollow"><meta name="viewport" content="width=device-width,initial-scale=1"><title></title><link rel="icon" href="data:,"><style>html,body{background:#000;margin:0;height:100%}</style></head><body></body></html>';
// no-transform: Cloudflare would otherwise add its own counting script to the empty page.
function nothing(request) {
  const page = opensPage(request);
  return new Response(request.method === 'HEAD' || !page ? null : NOTHING, { status: 404, headers: { 'Content-Type': page ? 'text/html; charset=utf-8' : 'text/plain', 'Cache-Control': 'no-store, no-transform', 'X-Robots-Tag': 'noindex, nofollow' } });
}

// The Windows app has no sign-in (link.js): it says which kind it is by a cookie of its own.
function signInPage(request) {
  return new Response(request && cookieOf(request, KIND) === 'windows' ? LINK_PAGE : PAGE, { status: 401, headers: { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex, nofollow', 'Referrer-Policy': 'same-origin' } });
}

async function bodyOf(request, most = 8192) {
  const text = await request.text();
  if (text.length > most) return {};
  try { const j = JSON.parse(text || '{}'); return j && typeof j === 'object' ? j : {}; } catch (_) { return {}; }
}
// A browser says where a request comes from; only the site's own pages may ask for a cookie.
const fromHere = (request) => { const o = request.headers.get('Origin'); return !o || o === SITE; };

async function ownerIds(env) {
  try { const l = JSON.parse(await env.USER_DATA.get('owner:uids') || '[]'); return Array.isArray(l) ? l : []; } catch (_) { return []; }
}
async function isOwner(env, user) {
  if (!user || !user.id) return false;
  const mail = String(user.email || '').toLowerCase(), confirmed = !!(user.email_confirmed_at || user.confirmed_at);
  const owners = String(env.DOOR_OWNER || '').toLowerCase().split(',').map((s) => s.trim()).filter(Boolean);
  if (confirmed && mail && owners.includes(mail)) return true;
  return (await ownerIds(env)).includes(user.id);
}

async function session(request, env, state) {
  const { access_token: token } = await bodyOf(request);
  if (typeof token !== 'string' || token.length < 20) return json({ error: 'no sign-in given' }, 400);
  let r;
  try { r = await fetch(env.SUPABASE_URL + '/auth/v1/user', { headers: { apikey: env.SUPABASE_ANON_KEY, Authorization: 'Bearer ' + token }, signal: AbortSignal.timeout(8000) }); } catch (_) { return json({ error: 'sign-in service did not answer' }, 503); }
  if (r.status === 401 || r.status === 403) return json({ error: 'sign-in has run out' }, 401);
  if (!r.ok) return json({ error: 'sign-in service did not answer' }, 503);
  const user = await r.json().catch(() => null);
  if (!await isOwner(env, user)) return json({ error: 'not this site\'s owner' }, 403);
  return json({ ok: true }, 200, { 'Set-Cookie': setCookie(await mint(env, { uid: user.id, app: appOf(request), days: DAYS, epoch: state.epoch }), DAYS * 86400) });
}

// ---- the code by e-mail. The relay (justhodl-door-relay) only ever writes to the owner's address it was set up with.
const LETTERS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
function newCode() { return [...crypto.getRandomValues(new Uint8Array(8))].map((b) => LETTERS[b & 31]).join(''); }

async function relay(env, body, ms = 20000) {
  const url = env.DOOR_RELAY || await env.USER_DATA.get('door:relay', { cacheTtl: 300 });
  if (!/^https:\/\/[a-z0-9]+\.lambda-url\.us-east-1\.on\.aws\/?$/.test(url || '')) throw new Error('no relay');
  return fetch(url, { method: 'POST', headers: { 'Content-Type': 'application/json', 'X-JH-Door': (await doorKeys(env)).key }, body: JSON.stringify(body), signal: AbortSignal.timeout(ms) });
}
async function sendCode(env) {
  const hour = 'door:mails:' + new Date().toISOString().slice(0, 13);
  const sent = parseInt(await env.USER_DATA.get(hour) || '0', 10) || 0;
  if (sent >= 6) return json({ error: 'too many codes' }, 429);
  await env.USER_DATA.put(hour, String(sent + 1), { expirationTtl: 7200 });
  const id = crypto.randomUUID(), code = newCode();
  await env.USER_DATA.put('door:code:' + id, await sign('code:' + id + ':' + code, (await doorKeys(env)).key), { expirationTtl: 900 });
  try {
    const r = await relay(env, { op: 'code', code: code.slice(0, 4) + '-' + code.slice(4) });
    if (!r.ok) return json({ error: 'mail not sent' }, 502);
  } catch (_) { return json({ error: 'mail not sent' }, 502); }
  return json({ ok: true, id });
}
async function checkCode(request, env, state) {
  const { id, code } = await bodyOf(request);
  if (!/^[0-9a-f-]{36}$/.test(String(id || '')) || !/^[A-Z0-9]{8}$/.test(String(code || ''))) return json({ error: 'wrong code' }, 401);
  const tries = 'door:tries:' + id, n = parseInt(await env.USER_DATA.get(tries) || '0', 10) || 0;
  if (n >= 8) return json({ error: 'too many tries' }, 429);
  // A code our own test wrote for its pretend phone (it ends in .proof): an hour's cookie that may read and allow nothing.
  const kept = await env.USER_DATA.get('door:code:' + id) || '', proof = kept.endsWith('.proof'), want = proof ? kept.slice(0, -6) : kept;
  if (!want || want !== await sign('code:' + id + ':' + code, (await doorKeys(env)).key)) {
    await env.USER_DATA.put(tries, String(n + 1), { expirationTtl: 900 });
    return json({ error: 'wrong code' }, 401);
  }
  await env.USER_DATA.delete('door:code:' + id);
  return json({ ok: true }, 200, { 'Set-Cookie': setCookie(await mint(env, { uid: proof ? 'proof' : 'code', app: appOf(request), days: proof ? 1 / 24 : DAYS, epoch: state.epoch }), proof ? 3600 : DAYS * 86400) });
}

// ---- handing the pages' own calls on, once the caller is known
async function handOn(request, env, url) {
  const m = /^\/_door\/([pabfw])(\/.*)$/.exec(url.pathname);
  if (!m) return json({ error: 'not found' }, 404);
  let [, kind, path] = m;
  const headers = new Headers(request.headers);
  for (const h of ['Cookie', 'Host', 'X-JH-App', 'X-JH-Rehearse', 'X-JH-Pass', 'X-JH-Door']) headers.delete(h);
  const init = { method: request.method, headers, redirect: 'manual' };
  if (request.method !== 'GET' && request.method !== 'HEAD') init.body = request.body;
  if (kind === 'p' || kind === 'a') {
    headers.set('X-JH-Door', (await doorKeys(env)).key);
    if (kind === 'a') headers.set('Origin', SITE);                         // a page of this site asking: what it says cross-site today
    const to = (kind === 'p' ? 'https://justhodl-data-proxy.raafouis.workers.dev' : 'https://api.justhodl.ai') + path + url.search;
    return (kind === 'p' ? env.DATA_PROXY : env.AI_PROXY).fetch(new Request(to, init));
  }
  if (kind === 'w') {                                                       // the push channel (live.html)
    if (headers.get('Upgrade') !== 'websocket') return json({ error: 'not found' }, 404);
    headers.set('X-JH-Door', (await doorKeys(env)).key); headers.set('Origin', SITE);
    return fetch('https://q7vco36knh.execute-api.us-east-1.amazonaws.com/prod' + url.search, { headers });
  }
  if (kind === 'b') {
    if (request.method !== 'GET' && request.method !== 'HEAD') return json({ error: 'read only' }, 405);
    const keep = new Headers();
    for (const h of ['Range', 'If-None-Match', 'If-Modified-Since', 'Accept']) if (headers.get(h)) keep.set(h, headers.get(h));
    return fetch(BUCKET + path + url.search, { method: request.method, headers: keep });
  }
  const f = /^\/([a-z0-9]{20,64})(\/.*)?$/.exec(path);
  if (!f || !ENGINES.has(f[1])) return json({ error: 'not one of this site\'s engines' }, 404);
  headers.delete('Referer'); headers.set('Origin', SITE);
  return fetch(`https://${f[1]}.lambda-url.us-east-1.on.aws${f[2] || '/'}${url.search}`, init);
}

async function own(request, env, url, state, who) {
  const post = request.method === 'POST';
  switch (url.pathname) {
    case '/_door/': return signInPage(request);
    case '/_door/door.js': return script(DOOR_JS);
    case '/_door/shim.js': return script(SHIM);
    case '/_door/status': return json({ signed_in: !!who, mode: who ? state.mode : undefined, until: who && who.exp ? new Date(who.exp * 1000).toISOString().slice(0, 10) : undefined });
    case '/_door/out': return post && fromHere(request) ? json({ ok: true }, 200, { 'Set-Cookie': setCookie('', 0) }) : json({ error: 'post only' }, 405);
    case '/_door/session': return post && fromHere(request) ? session(request, env, state) : json({ error: 'post only' }, 405);
    case '/_door/tags':                                                      // the marker colors on his chart indicators, kept the same way
    case '/_door/names': {                                                   // the names he gives his tickers and lists (names.js)
      if (request.method !== 'GET' && !(post && fromHere(request))) return json({ error: 'post only' }, 405);
      return names(request, env, { who, uid: who && (who.uid === 'code' ? (await ownerIds(env))[0] : who.uid), json, slot: url.pathname.slice(7) });
    }
    case '/_door/code/send': return post && fromHere(request) ? sendCode(env) : json({ error: 'post only' }, 405);
    case '/_door/code/check': return post && fromHere(request) ? checkCode(request, env, state) : json({ error: 'post only' }, 405);
  }
  if (url.pathname.startsWith('/_door/link/')) return post && fromHere(request) && appOf(request) ? link(request, env, url, { state, who, body: await bodyOf(request), json, setCookie, days: DAYS }) : json({ error: 'post only' }, 405);
  return who ? handOn(request, env, url) : refusal();
}

// What the shim does for a page's calls, for the files a page names in its own markup.
const PLACES = [
  [/^(?:https:)?\/\/justhodl-data-proxy\.raafouis\.workers\.dev(?=\/)/i, '/_door/p'],
  [/^(?:https:)?\/\/api\.justhodl\.ai(?=\/)/i, '/_door/a'],
  [/^(?:https:)?\/\/(?:justhodl-dashboard-live\.s3(?:[.-]us-east-1)?\.amazonaws\.com|s3(?:[.-]us-east-1)?\.amazonaws\.com\/justhodl-dashboard-live)(?=\/)/i, '/_door/b'],
];
export function through(src) {
  for (const [from, to] of PLACES) if (from.test(src || '')) return String(src).replace(from, to);
  return null;
}

// The page from the site, with the script in front. Its version tag changes, so a copy a browser kept from before the
// door (without the script) is not confirmed as current.
async function page(request, plain) {
  if (plain) return fetch(request);
  const headers = new Headers(request.headers), asked = headers.get('If-None-Match') || '';
  const ours = asked.includes(TAG);
  for (const h of ['X-JH-Rehearse', 'X-JH-App', 'Cookie']) headers.delete(h);     // the page's host needs none of them
  if (opensPage(request)) {
    headers.delete('If-Modified-Since');
    if (ours) headers.set('If-None-Match', asked.split(TAG).join('')); else headers.delete('If-None-Match');
  }
  const r = await fetch(new Request(request, { headers }));
  const html = /text\/html/.test(r.headers.get('Content-Type') || '');
  if (!html && !(r.status === 304 && opensPage(request))) return r;
  const out = new Response(r.body, r), etag = r.headers.get('ETag');
  if (etag) out.headers.set('ETag', etag.replace(/"$/, TAG + '"'));
  out.headers.set('Cache-Control', 'private, no-cache');
  if (!html || r.status === 304 || request.method === 'HEAD') return out;
  return new HTMLRewriter()
    .on('head', { element(e) { e.prepend('<script src="/_door/shim.js"></script>', { html: true }); } })
    .on('script[src], img[src], iframe[src], video[src], audio[src], source[src], embed[src]', { element(e) { const to = through(e.getAttribute('src')); if (to) e.setAttribute('src', to); } })
    .transform(out);
}

// While the service secret is being changed a cookie signed with the old one is signed again, for the same time, but only for an
// installed app that was named (KV door:carry:<its mark>) or a computer his phone allowed: whoever could have made such a cookie
// himself gets nothing that outlives the change.
async function carried(env, who) {
  if (!who || who.how !== 'cookie' || !who.second || !/^[A-Za-z0-9_-]{43}$/.test(who.d || '')) return false;
  try { return !!(await env.USER_DATA.get('door:carry:' + who.d) || await env.USER_DATA.get('door:device:' + who.d)); } catch (_) { return false; }
}
async function handle(request, env, ctx) {
  const url = new URL(request.url), state = await doorState(env), mode = await modeFor(request, env, state);
  const mine = url.pathname.startsWith('/_door/');
  if (mode !== 'on' && !mine) return fetch(request);
  if (url.hostname === 'www.justhodl.ai' && mode === 'on' && request.method === 'GET') { url.hostname = 'justhodl.ai'; return Response.redirect(url.href, 301); }
  await openBucket(env);
  const who = await known(request, env, state);
  if (!who && request.method === 'GET' && url.pathname === WAY_BACK) return fetch(request);
  if (!who && !appOf(request)) return nothing(request);
  // The phone app's own updates: open in the bucket as well, so an app whose sign-in is gone can still become the version that mends it.
  if (!who && request.method === 'GET' && !url.search && /^\/_door\/b\/data\/desktop\/phone\/(?:latest\.json|ui-\d+\.json)$/.test(url.pathname)) return fetch(BUCKET + url.pathname.slice('/_door/b'.length));
  await noteSecond(request, env, ctx, who, 'door');
  if (who && who.how === 'cookie' && who.second) {
    const keep = await carried(env, who), secs = who.exp - Math.floor(Date.now() / 1000);
    const r = mine ? await own(request, env, url, state, keep || !url.pathname.startsWith('/_door/link/') ? who : null) : await page(request, false);
    if (!keep || r.status === 101 || r.headers.get('Set-Cookie')) return r;
    const again = new Response(r.body, r);
    again.headers.append('Set-Cookie', setCookie(await mint(env, { uid: who.uid, app: appOf(request), days: secs / 86400, epoch: state.epoch }), secs));
    return again;
  }
  if (mine) return own(request, env, url, state, who);
  if (!who) {
    if (PUBLIC.has(url.pathname)) return fetch(request);
    return opensPage(request) ? signInPage(request) : refusal();
  }
  // Checks that compare the page's bytes ask with the pass and get the page as it was published.
  const answer = await page(request, who.how !== 'cookie');
  if (who.how === 'cookie' && Date.now() / 1000 - who.iat > RENEW_AFTER_S && opensPage(request)) {
    const renewed = new Response(answer.body, answer);
    renewed.headers.append('Set-Cookie', setCookie(await mint(env, { uid: who.uid, app: appOf(request), days: DAYS, epoch: state.epoch }), DAYS * 86400));
    return renewed;
  }
  return answer;
}

export default {
  async fetch(request, env, ctx) {
    try { return await handle(request, env, ctx); } catch (e) {
      // While the door is off a fault here must not touch the site; once it is on a fault must not open it.
      let mode = 'on';
      try { mode = (await doorState(env)).mode; } catch (_) { /* stays shut */ }
      if (mode !== 'on' && !request.bodyUsed && !new URL(request.url).pathname.startsWith('/_door/')) return fetch(request);
      console.error('door', String(e && e.stack || e).slice(0, 400));
      return json({ error: 'the sign-in door had a fault, try again' }, 503);
    }
  },
};
