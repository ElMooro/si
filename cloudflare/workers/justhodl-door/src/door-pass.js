// The sign-in door, the part every Worker shares (Khalid, 2026-12-23: "Yes, add a sign-in").
//
// justhodl.ai is one person's website. When the door is on, a request is answered only if it carries one of:
//   * the door's cookie     - given by the justhodl-door Worker to the owner's own signed-in account, signed with the door key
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
// (DOOR_KEY, DOOR_PASS). aws/shared/jh_pass.py makes the same values. Changing ADMIN_TOKEN changes them all: the
// bucket policy and the engines' stored pass must be written again in the same step (docs/ops/SIGN_IN_DOOR.md).
//
// The same file is kept in each Worker's src/ (wrangler bundles one folder at a time); tests/worker-door.test.js
// refuses a difference between the copies.

export const COOKIE = '__Secure-jh_door';
const MODES = new Set(['off', 'watch', 'on']);
const DEFAULT_MODE = 'off';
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

export async function doorKeys(env) {
  const g = globalThis.__jhDoorKeys = globalThis.__jhDoorKeys || { from: null, v: {} };
  const from = [env.ADMIN_TOKEN, env.DOOR_KEY, env.DOOR_PASS].map((x) => x || '').join('\n');
  if (g.from !== from) {
    const make = (use, given) => given || (env.ADMIN_TOKEN ? sign('jh-door:' + use + ':v1', env.ADMIN_TOKEN) : '');
    const [key, pass, bucket] = await Promise.all([make('key', env.DOOR_KEY), make('pass', env.DOOR_PASS), make('bucket', '')]);
    g.v = { key, pass, bucket }; g.from = from;
  }
  return g.v;
}

// A cookie value: what it says, then its signature. `ep` is the round: raising door:epoch in KV signs every device out.
export async function mint(env, { uid, days = 180, now = Date.now(), epoch = 0 }) {
  const body = b64(te.encode(JSON.stringify({ v: 1, uid, iat: Math.floor(now / 1000), exp: Math.floor(now / 1000) + days * 86400, ep: epoch })));
  return body + '.' + await sign('door:' + body, (await doorKeys(env)).key);
}
export async function read(env, value, { now = Date.now(), epoch = 0 } = {}) {
  const { key } = await doorKeys(env);
  if (!key || !value) return null;
  const [body, mac] = String(value).split('.');
  if (!body || !mac || !same(mac, await sign('door:' + body, key))) return null;
  try {
    const t = JSON.parse(unb64(body));
    return t && t.v === 1 && t.uid && t.exp * 1000 > now && (t.ep || 0) >= epoch ? t : null;
  } catch (_) { return null; }
}
export function cookieOf(request) {
  for (const part of String(request.headers.get('Cookie') || '').split(';')) {
    const i = part.indexOf('=');
    if (i > 0 && part.slice(0, i).trim() === COOKIE) return part.slice(i + 1).trim();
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
  const t = await read(env, cookieOf(request), { epoch: (state && state.epoch) || 0 });
  return t ? { how: 'cookie', ...t } : null;
}

// The mode as this one request sees it: a holder of the pass may rehearse "on" while the door is still off.
export async function modeFor(request, env, state) {
  const asked = request.headers.get('X-JH-Rehearse');
  return asked && same(asked, (await doorKeys(env)).pass) ? 'on' : state.mode;
}

export function refusal(extra) {
  return new Response(JSON.stringify({ error: 'sign in', reason: 'This is a personal website for personal use.' }), {
    status: 401, headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store', 'X-Robots-Tag': 'noindex', ...(extra || {}) } });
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
  if (await known(request, env, state)) return null;
  if (mode === 'watch') { seen(request, url, env, ctx, name); return null; }
  return refusal(headers);
}

// Our own addresses outside Cloudflare: the bucket is opened to the Workers by a value its policy asks for.
const BUCKET = /^https:\/\/(?:justhodl-dashboard-live\.s3(?:\.us-east-1)?\.amazonaws\.com|s3\.amazonaws\.com\/justhodl-dashboard-live)\//;
export async function openBucket(env) {
  const g = globalThis;
  if (g.fetch.__jhBucket) return;
  const value = (await doorKeys(env)).bucket;
  if (!value || g.fetch.__jhBucket) return;
  const plain = g.fetch;
  const opened = function (input, init) {
    const url = typeof input === 'string' ? input : input instanceof URL ? input.href : input && input.url;
    if (!BUCKET.test(String(url || ''))) return plain.call(g, input, init);
    const given = (init && init.headers) || (typeof input === 'object' && !(input instanceof URL) && input.headers) || {};
    const headers = given instanceof Headers || Array.isArray(given) ? new Headers(given) : { ...given, Referer: value };
    if (headers instanceof Headers) headers.set('Referer', value);
    return plain.call(g, input, { ...(init || {}), headers });
  };
  opened.__jhBucket = true;
  g.fetch = opened;
}
