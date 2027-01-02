// The sign-in door, the part every Worker shares (Khalid, 2026-12-23: "Yes, add a sign-in").
//
// justhodl.ai is one person's system, and it opens in the desktop app only (Khalid, 2026-12-23: "nothing should show up on
// the website. You can only see the syetem in the desktop app"). When the door is on, a request is answered only if it
// carries one of:
//   * the door's cookie with the app's own key (X-JH-App). The cookie is given by the justhodl-door Worker to the owner's
//     signed-in account, is signed with the door key, and names the one installed app it was given to: that app keeps a
//     random key of its own and sends it with every request, so the cookie opens nothing in a browser
//   * X-JH-Door             - one of our Workers handing a request on after it has checked it (the door key)
//   * X-JH-Pass             - our own engines, scheduled checks and proofs (the pass)
//   * X-JH-Service-Token    - the service role that already existed (ADMIN_TOKEN)
//
// Modes, kept in KV under door:mode so a change needs no deploy:
//   off    nothing is asked (how the site was before)
//   watch  everything is answered, and who would have been refused is counted (KV door:seen:*)
//   on     a stranger is refused
// KV unreachable: the last mode this isolate saw, else DEFAULT_MODE below.
//
// The door's values (key, pass, bucket value) are made from the service secret the data proxy already holds, each for
// one use, so its reviewed configuration does not change. A Worker without that secret is given the values it needs
// (DOOR_KEY, DOOR_PASS). aws/shared/jh_pass.py makes the same values. While the service secret is being changed a second one is
// known too (ADMIN_TOKEN_2, or DOOR_KEY_2 and DOOR_PASS_2): it is accepted beside the first and every use of it is counted
// (KV door:second:*), so nothing goes dark on the way. How to change it: docs/ops/SIGN_IN_DOOR.md.
//
// The same file is kept in each Worker's src/ (wrangler bundles one folder at a time); tests/worker-door.test.js
// refuses a difference between the copies.

export const COOKIE = '__Secure-jh_door', APP_COOKIE = '__Secure-jh_app';
const MODES = new Set(['off', 'watch', 'on']);
const DEFAULT_MODE = 'on';
const MODE_MS = 30000;
const te = new TextEncoder();

function same(a, b) {
  a = String(a || ''); b = String(b || '');
  if (!a.length || a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}
const b64 = (bytes) => btoa(String.fromCharCode(...new Uint8Array(bytes))).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
const unb64 = (s) => atob(String(s).replace(/-/g, '+').replace(/_/g, '/'));

export async function sign(text, secret) {
  const key = await crypto.subtle.importKey('raw', te.encode(secret), { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
  return b64(await crypto.subtle.sign('HMAC', key, te.encode(text)));
}

// `second`: the other set of values while the secret is being changed, else null.
export async function doorKeys(env) {
  const g = globalThis.__jhDoorKeys = globalThis.__jhDoorKeys || { from: null, v: {} };
  const from = [env.ADMIN_TOKEN, env.DOOR_KEY, env.DOOR_PASS, env.ADMIN_TOKEN_2, env.DOOR_KEY_2, env.DOOR_PASS_2].map((x) => x || '').join('\n');
  if (g.from !== from) {
    const set = async (token, k, p) => {
      const make = (use, given) => given || (token ? sign('jh-door:' + use + ':v1', token) : '');
      const [key, pass, bucket] = await Promise.all([make('key', k), make('pass', p), make('bucket', '')]);
      return { key, pass, bucket, token: token || '' };
    };
    const [one, two] = await Promise.all([set(env.ADMIN_TOKEN, env.DOOR_KEY, env.DOOR_PASS), set(env.ADMIN_TOKEN_2, env.DOOR_KEY_2, env.DOOR_PASS_2)]);
    g.v = { ...one, second: two.key && two.key !== one.key ? two : null }; g.from = from;
  }
  return g.v;
}

// A cookie value: what it says, then its signature. `ep` is the round: raising door:epoch in KV signs every device out.
export async function mint(env, { uid, app, days = 180, now = Date.now(), epoch = 0 }) {
  const body = b64(te.encode(JSON.stringify({ v: 1, uid, d: await appMark(app), iat: Math.floor(now / 1000), exp: Math.floor(now / 1000) + days * 86400, ep: epoch })));
  return body + '.' + await sign('door:' + body, (await doorKeys(env)).key);
}
export async function read(env, value, { now = Date.now(), epoch = 0 } = {}) {
  const { key, second } = await doorKeys(env);
  if (!key || !value) return null;
  const [body, mac] = String(value).split('.');
  if (!body || !mac) return null;
  const first = same(mac, await sign('door:' + body, key));
  if (!first && !(second && same(mac, await sign('door:' + body, second.key)))) return null;
  try {
    const t = JSON.parse(unb64(body));
    return t && t.v === 1 && t.uid && t.exp * 1000 > now && (t.ep || 0) >= epoch ? { ...t, ...(first ? {} : { second: true }) } : null;
  } catch (_) { return null; }
}
// The installed app's own key (its pages send it as a cookie the app put there itself, its own reads and our proofs as a
// header), and the mark of it the owner's cookie carries.
export function appOf(request) { const a = request.headers.get('X-JH-App') || cookieOf(request, APP_COOKIE); return /^[A-Za-z0-9_-]{43}$/.test(a) ? a : ''; }
export async function appMark(app) { return app ? b64(await crypto.subtle.digest('SHA-256', te.encode('jh-app:' + app))) : ''; }
export function cookieOf(request, name = COOKIE) {
  for (const part of String(request.headers.get('Cookie') || '').split(';')) {
    const i = part.indexOf('=');
    if (i > 0 && part.slice(0, i).trim() === name) return part.slice(i + 1).trim();
  }
  return '';
}

export async function doorState(env, now = Date.now()) {
  const g = globalThis.__jhDoor = globalThis.__jhDoor || { at: 0, mode: null, epoch: 0 };
  if (!(await doorKeys(env)).key || !env.USER_DATA) return { mode: 'off', epoch: 0 };       // not set up here: as before
  if (g.mode && now - g.at < MODE_MS) return g;
  try {
    const [mode, epoch] = await Promise.all([env.USER_DATA.get('door:mode'), env.USER_DATA.get('door:epoch')]);
    g.mode = MODES.has(mode) ? mode : DEFAULT_MODE;
    g.epoch = parseInt(epoch || '0', 10) || 0;
    g.at = now;
  } catch (_) {
    if (!g.mode) return { mode: DEFAULT_MODE, epoch: 0 };
  }
  return g;
}

// Who is asking? null = nobody we know.
export async function known(request, env, state) {
  const h = request.headers, k = await doorKeys(env);
  if (k.key && same(h.get('X-JH-Door'), k.key)) return { how: 'door' };
  if (k.pass && same(h.get('X-JH-Pass'), k.pass)) return { how: 'pass' };
  if (env.ADMIN_TOKEN && same(h.get('X-JH-Service-Token'), env.ADMIN_TOKEN)) return { how: 'service' };
  const b = k.second;
  if (b && (same(h.get('X-JH-Door'), b.key) || same(h.get('X-JH-Pass'), b.pass) || same(h.get('X-JH-Service-Token'), b.token))) return { how: same(h.get('X-JH-Door'), b.key) ? 'door' : same(h.get('X-JH-Pass'), b.pass) ? 'pass' : 'service', second: true };
  const app = appOf(request);
  if (!app) return null;
  const t = await read(env, cookieOf(request), { epoch: (state && state.epoch) || 0 });
  return t && same(t.d, await appMark(app)) ? { how: 'cookie', ...t } : null;
}

// The mode as this one request sees it: a holder of the pass may rehearse "on" while the door is still off.
export async function modeFor(request, env, state) {
  const asked = request.headers.get('X-JH-Rehearse');
  if (!asked) return state.mode;
  const { pass, second } = await doorKeys(env);
  return same(asked, pass) || (second && same(asked, second.pass)) ? 'on' : state.mode;
}

// While the secret is being changed: who still comes with the second one, by kind of caller, never a value or an address. Also
// which installed app a cookie belongs to (the mark the cookie itself carries), so a device can be carried over by name.
export async function noteSecond(request, env, ctx, who, name) {
  try {
    const { second } = await doorKeys(env);
    if (!second || !env.USER_DATA) return;
    const h = request.headers, kinds = [];
    if (same(h.get('X-JH-Door'), second.key)) kinds.push('door');
    if (same(h.get('X-JH-Pass'), second.pass)) kinds.push('pass');
    if (same(h.get('X-JH-Service-Token'), second.token)) kinds.push('service');
    if (same(h.get('X-JH-Rehearse'), second.pass)) kinds.push('rehearse');
    if (who && who.how === 'cookie') kinds.push((who.second ? 'cookie-second:' : 'cookie:') + String(who.d).slice(0, 12) + (who.uid === 'proof' ? ':proof' : ''));
    if (!kinds.length) return;
    const g = globalThis.__jhDoorSecond = globalThis.__jhDoorSecond || { n: {}, put: {}, id: crypto.randomUUID().slice(0, 8) }, now = Date.now();
    const cf = request.cf || {}, ua = String(h.get('User-Agent') || '-').replace(/[\d.]+/g, '#').slice(0, 60), path = new URL(request.url).pathname.split('/').slice(0, who && who.how === 'cookie' ? 2 : 4).join('/').slice(0, 48);
    const what = [kinds.join('+'), ua, request.method, path, cf.asn || '-', cf.region || '-'].join(' | ').slice(0, 300);
    if (!(what in g.n) && Object.keys(g.n).length >= 200) return;
    g.n[what] = (g.n[what] || 0) + 1;
    const kind = kinds.join('+');
    if (now - (g.put[kind] || 0) < 60000) return;                         // each kind is written at once, then at most once a minute
    g.put[kind] = now;
    const p = env.USER_DATA.put('door:second:' + (name || 'w') + ':' + g.id, JSON.stringify({ at: now, n: g.n }), { expirationTtl: 2 * 86400 }).catch(() => {});
    if (ctx && ctx.waitUntil) ctx.waitUntil(p); else await p;
  } catch (_) { /* counting must never cost an answer */ }
}

export function refusal(extra) {
  return new Response(null, {
    status: 401, headers: { 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex', ...(extra || {}) } });
}

// While watching: a count per isolate, written at most once every five minutes. Kinds of caller only: no address, no query.
function seen(request, url, env, ctx, name) {
  try {
    const g = globalThis.__jhDoorSeen = globalThis.__jhDoorSeen || { n: {}, at: Date.now(), id: crypto.randomUUID().slice(0, 8) };
    const cf = request.cf || {};
    const ua = String(request.headers.get('User-Agent') || '-').replace(/[\d.]+/g, '#').slice(0, 60);
    const from = String(request.headers.get('Origin') || '').replace(/^https?:\/\//, '').slice(0, 40);
    const path = url.pathname.split('/').slice(0, 3).join('/').slice(0, 48);
    const key = [cf.asn || '-', String(cf.asOrganization || '-').slice(0, 28), ua, from, request.method, path].join(' | ');
    if (g.n[key] || Object.keys(g.n).length < 400) g.n[key] = (g.n[key] || 0) + 1;
    if (Date.now() - g.at > 300000) {
      const doc = JSON.stringify(g.n);
      g.n = {}; g.at = Date.now();
      ctx.waitUntil(env.USER_DATA.put('door:seen:' + (name || 'w') + ':' + new Date().toISOString().slice(0, 16) + ':' + g.id, doc, { expirationTtl: 4 * 86400 }).catch(() => {}));
    }
  } catch (_) { /* counting must never cost an answer */ }
}

// For the Workers behind the door: null = go on, a Response = refused.
export async function doorCheck(request, env, ctx, { open = [], headers, name } = {}) {
  if (request.method === 'OPTIONS') return null;
  const state = await doorState(env), mode = await modeFor(request, env, state);
  if (mode === 'off') return null;
  const url = new URL(request.url);
  if (open.some((p) => typeof p === 'string' ? p === url.pathname : p.test(url.pathname))) return null;
  const who = await known(request, env, state);
  if (who) { await noteSecond(request, env, ctx, who, name); return null; }
  if (mode === 'watch') { seen(request, url, env, ctx, name); return null; }
  return refusal(headers);
}

// Our own addresses outside Cloudflare: the bucket is opened to the Workers by a value its policy asks for.
const BUCKET = /^https:\/\/(?:justhodl-dashboard-live\.s3(?:\.us-east-1)?\.amazonaws\.com|s3\.amazonaws\.com\/justhodl-dashboard-live)\//;
// Engines that answer at an address of their own are told who asks (aws/shared/door_guard.py), by the door key.
// These are the ones a page or a Worker calls; no other address is ever given it.
const ENGINE = /^https:\/\/([a-z0-9]{20,64})\.lambda-url\.us-east-1\.on\.aws(?=[/?#]|$)/;
export const ENGINES = new Set(`
35t3serkv4gn2hk7utwvp7t2sa0flbum 4dgpa7mv5dfipsh3gi2xim6uja0igozb 6nkrwmk2ntjx54okqvtzokosb40whvfb 7qufoauxzhqwnrsmdjjwt46wy40zzdyp
a2orhvvfva3kh5r6jx5soijcbm0uecuw atjkdhikbinborcc2pujbs3jxm0iugqe bjr4vvgjakstv4juaxnhtcq7aq0xmaft c6bhlnugikpdjulunpf6qeu66q0ugtbg
ch5q2v5shekw5cxa5juzio2cd40gcasn e726eujwijpeg2slgssddw2yee0stboa enxmdjjowjfwiydpslyykokjee0qdvml fqb6ztg7v6ax4qzylimqjiezmq0kqyyy
g65enkjk3uu4woaoy764ow3q340sppvg hnqqkbf7y6avoda5v4rexwk3440ibbru iru4ado3aki625pnswcpycrniq0ctjba k6tl5hqdw6ajgw4kiwcnxhe4jm0ovcul
kzwn6o5kbm7kqdqoioiw32hd4m0rzzsr mjqyipzzwjcmx44irtvijecswm0nkikf mxfefd5s3l4kp7ywx4ztlboqui0jrmkc nqzbtg3pnxhcyj4rdlmft2vu4y0xxfvk
nu4umjskc25osscrbmqh3o2gte0utlkx nwjtcrf4xwkc6n5r6u3vw7ub6m0wgpiv obcsgkzlvicwc6htdmj5wg6yae0tfmya qgmut34alss5bvacffyklqqs3a0ckday
rtfrjcj43osvg4u4vza5bhf4pm0udfmo ru3djltl3oucvsocjrih37sowu0fxgkm s57bexwijusq7jukyxishguffe0nukpw s6ascg5dntry5w5elqedee77na0fcljz
sajhxaiui7tijd54pbqzeibzee0xgxho tgo66l3w3s2trxoizqowfwvo240wclyw us3uynmi23u676v3szd27ldwuq0jeqee vsxv2775x5aojiuwaoqb7wipam0rmuln
w4bvakowhpbkvy3mqkzp66xfaa0kpfqi zh3c6izcbzcqwcia4m6dmjnupy0dbnns zmwuxvqqwexxzzgrw7g2ayql6i0fqrpi zsgb72zf4ayw6ajw7phbyq6wzq0haobh kin3erhrht63e6j7iwbckozy4u0lxsga`.trim().split(/\s+/));
export async function openBucket(env) {
  const g = globalThis;
  if (g.fetch.__jhBucket) return;
  const { bucket, key, token, second } = await doorKeys(env);
  if (!(bucket || key) || g.fetch.__jhBucket) return;
  const plain = g.fetch;
  const opened = function (input, init) {
    const url = String((typeof input === 'string' ? input : input instanceof URL ? input.href : input && input.url) || '');
    const engine = ENGINE.exec(url), name = BUCKET.test(url) ? 'Referer' : 'X-JH-Door';
    const value = name === 'Referer' ? bucket : engine && ENGINES.has(engine[1]) ? key : '';
    if (!value) return second ? either(input, init, url) : plain.call(g, input, init);
    const given = (init && init.headers) || (typeof input === 'object' && !(input instanceof URL) && input.headers) || {};
    const headers = given instanceof Headers || Array.isArray(given) ? new Headers(given) : { ...given, [name]: value };
    if (headers instanceof Headers) headers.set(name, value);
    // An engine that was not started again yet knows the other secret only: it is told both.
    if (second && name === 'X-JH-Door') { if (headers instanceof Headers) headers.set('X-JH-Pass', second.pass); else headers['X-JH-Pass'] = second.pass; }
    return second ? either(input, { ...(init || {}), headers }, url) : plain.call(g, input, { ...(init || {}), headers });
  };
  // While the secret is being changed: a call that carries one of our own values and is refused is asked once more with the other.
  const OURS = /^https:\/\/[a-z0-9]+\.(?:lambda-url\.us-east-1\.on\.aws|execute-api\.us-east-1\.amazonaws\.com)(?=[/?#]|$)/;
  async function either(input, init, url) {
    const r = await plain.call(g, input, init);
    if ((r.status !== 401 && r.status !== 403) || !OURS.test(url) || typeof input !== 'string' || !(init && init.headers) || (init.body != null && typeof init.body !== 'string')) return r;
    const h = new Headers(init.headers), was = [['X-JH-Service-Token', token, second.token], ['X-JH-Door', key, second.key]].filter(([n, one, two]) => one && two && same(h.get(n), one));
    if (!was.length) return r;
    for (const [n, , two] of was) h.set(n, two);
    return plain.call(g, input, { ...init, headers: h });
  }
  opened.__jhBucket = true;
  g.fetch = opened;
}
