'use strict';
// His computer known without a sign-in (Khalid, 2026-12-25: "The desktop app shouldnt have no sign in").
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), crypto = require('node:crypto');
const W = path.join(__dirname, '../cloudflare/workers'), read = (w, f) => fs.readFileSync(path.join(W, w, 'src', f), 'utf8');
const asData = (s) => 'data:text/javascript;base64,' + Buffer.from(s).toString('base64');
const passUrl = asData(read('justhodl-door', 'door-pass.js'));
async function door() {
  let s = read('justhodl-door', 'index.js').replace("'./link.js'", `'${asData(read('justhodl-door', 'link.js').replace("'./door-pass.js'", `'${passUrl}'`))}'`);
  for (const f of ['shim.js', 'page.js', 'names.js']) s = s.replace(`'./${f}'`, `'${asData(read('justhodl-door', f))}'`);
  return (await import(asData(s.replace("'./door-pass.js'", `'${passUrl}'`)))).default;
}
class KV { constructor() { this.m = new Map([['door:mode', 'watch']]); } async get(k) { return this.m.has(k) ? this.m.get(k) : null; } async put(k, v, o) { this.m.set(k, String(v)); (this.ttl = this.ttl || {})[k] = o && o.expirationTtl; } async delete(k) { this.m.delete(k); } async list({ prefix }) { return { keys: [...this.m.keys()].filter((k) => k.startsWith(prefix)).map((name) => ({ name })) }; } }
const SITE = 'https://justhodl.ai', PC = 'p'.repeat(43), PHONE = 'f'.repeat(43), OTHER = 'x'.repeat(43);
async function world() {
  globalThis.__jhDoor = undefined;
  const asked = [], P = await import(passUrl), kv = new KV();
  const env = { ADMIN_TOKEN: 'test-admin-secret-0123456789', USER_DATA: kv, DATA_PROXY: { fetch: async (r) => { asked.push([r.url, r.headers.get('X-JH-Door'), await r.json()]); return Response.json({ access_token: 'a', refresh_token: 'r' }); } } };
  const cookie = P.COOKIE + '=' + await P.mint(env, { uid: 'owner-1', app: PHONE }), d = await door();
  const go = async (what, body, { app = PC, ip = '1.2.3.4', cookie: c, method = 'POST', origin, asn = 7 } = {}) => {
    const q = new Request(SITE + '/_door/link/' + what, { method, body: method === 'POST' ? JSON.stringify(body || {}) : undefined, headers: { ...(app ? { 'X-JH-App': app } : {}), 'CF-Connecting-IP': ip, ...(c ? { Cookie: c } : {}), ...(origin ? { Origin: origin } : {}) } });
    Object.defineProperty(q, 'cf', { value: { country: 'US', region: 'Alabama', asn } });
    const r = await d.fetch(q, env); return { status: r.status, set: r.headers.get('Set-Cookie'), body: await r.json().catch(() => ({})) };
  };
  return { env, kv, go, cookie, asked, P, d };
}
test('a computer gets nothing until the phone allows it, and then it is in for good', async () => {
  const { go, cookie, asked, kv, env, P } = await world();
  const a = await go('open', { name: 'HP-LAPTOP', session: true });
  assert.equal(a.body.linked, false); assert.match(a.body.number, /^\d{6}$/); assert.equal(a.set, null); assert.equal(asked.length, 0);
  assert.equal((await go('open', {})).body.number, a.body.number, 'the number stays');
  assert.ok(![...kv.m.values()].join().includes(PC), 'the key itself is never stored');
  const w = await go('waiting', {}, { app: PHONE, cookie });
  assert.deepEqual(w.body.asks.map((x) => [x.name, x.number]), [['HP-LAPTOP', a.body.number]]);
  assert.equal((await go('answer', { id: w.body.asks[0].id }, { app: PHONE, cookie })).status, 200);
  const b = await go('open', { session: true });
  assert.equal(b.body.linked, true); assert.equal(b.body.session.access_token, 'a'); assert.match(b.set, /^__Secure-jh_door=.*HttpOnly/);
  assert.deepEqual(asked[0][2], { uid: 'owner-1' }); assert.equal(asked[0][1], (await P.doorKeys(env)).key);
  assert.equal((await go('open', {})).body.session, undefined, 'a sign-in only when asked for');
  const c = b.set.split(';')[0], ask = (h) => P.known(new Request(SITE, { headers: h }), env, { epoch: 0 });
  assert.equal((await ask({ Cookie: c, 'X-JH-App': PC })).uid, 'owner-1');
  assert.equal(await ask({ Cookie: c, 'X-JH-App': OTHER }), null, 'the cookie is good on this computer only'); assert.equal(await ask({ Cookie: c }), null);
  assert.equal((await go('waiting', {}, { app: PHONE, cookie })).body.asks.length, 0);
});
test('another copy of the app, a stranger and a browser stay out', async () => {
  const { go, cookie } = await world();
  const a = await go('open', { name: 'Mine' }), x = await go('open', { name: 'Not mine' }, { app: OTHER, ip: '9.9.9.9' });
  for (const what of ['waiting', 'answer']) { assert.equal((await go(what, { number: x.body.number }, { app: OTHER })).status, 401); assert.equal((await go(what, { number: x.body.number }, { app: OTHER, cookie })).status, 401, "the phone's cookie in another app"); }
  const w = (await go('waiting', {}, { app: PHONE, cookie })).body.asks;
  assert.equal(w[0].number, a.body.number, 'the computer on this network comes first'); assert.equal(w[1].number, undefined, 'one elsewhere shows no number');
  assert.equal((await go('answer', { id: w[1].id }, { app: PHONE, cookie })).status, 409, 'a tap never allows a computer on another network');
  await go('answer', { id: w[0].id }, { app: PHONE, cookie });
  assert.equal((await go('open', { session: true }, { app: OTHER, ip: '9.9.9.9' })).body.linked, false);
  assert.equal((await go('open', {}, { app: '' })).status, 404); assert.equal((await go('open', {}, { origin: 'https://evil.example' })).status, 405);
  assert.equal((await go('answer', { id: w[1].id, no: true }, { app: PHONE, cookie })).status, 200);
  assert.deepEqual((await go('open', {}, { app: OTHER, ip: '9.9.9.9' })).body, { linked: false, refused: true });
});
test('the number can be typed from anywhere, a wrong one opens nothing, and signing out everywhere forgets the computer', async () => {
  const { go, cookie, kv } = await world(), a = await go('open', {});
  assert.equal((await go('answer', { number: '000000' }, { app: PHONE, cookie, ip: '8.8.8.8', asn: 1 })).status, 404);
  assert.equal((await go('answer', { number: a.body.number.replace(/^(...)/, '$1 ') }, { app: PHONE, cookie, ip: '8.8.8.8', asn: 1 })).status, 200);
  assert.equal((await go('open', {})).body.linked, true);
  kv.m.set('door:epoch', '1'); globalThis.__jhDoor = undefined;
  assert.equal((await go('open', {})).body.linked, false);
});
test('a computer already in as the owner is allowed without the phone; a test cookie never is', async () => {
  const { go, env, P } = await world();
  const mine = P.COOKIE + '=' + await P.mint(env, { uid: 'code', app: PC }), proof = P.COOKIE + '=' + await P.mint(env, { uid: 'proof', app: OTHER });
  assert.equal((await go('open', {}, { cookie: mine })).body.linked, true); assert.equal((await go('open', {})).body.linked, true);
  assert.equal((await go('open', {}, { app: OTHER, cookie: proof })).body.linked, false);
});
test("the build's own test allows a computer for its 25 minutes and no longer; a proof cookie allows nothing", async () => {
  const { go, env, P, kv } = await world(), a = await go('open', {}), D = 1500 / 86400;
  const proof = P.COOKIE + '=' + await P.mint(env, { uid: 'proof', app: PHONE }), brief = P.COOKIE + '=' + await P.mint(env, { uid: 'code', app: PHONE, days: D });
  assert.equal((await go('answer', { number: a.body.number }, { app: PHONE, cookie: proof })).status, 401);
  assert.equal((await go('answer', { number: a.body.number }, { app: PHONE, cookie: brief })).status, 200);
  const k = [...kv.m.keys()].find((x) => x.startsWith('door:device:')); assert.ok(kv.ttl[k] > 1400 && kv.ttl[k] <= 1500);
  const b = await go('open', { session: true }); assert.equal(b.body.linked, true); assert.equal(b.body.session.refresh_token, '');
  const age = +/Max-Age=(\d+)/.exec(b.set)[1]; assert.ok(age > 1400 && age <= 1500);
  const t = await P.read(env, b.set.split(';')[0].split('=').slice(1).join('=')); assert.ok(t.exp - Date.now() / 1000 <= 1501);
  const dev = JSON.parse(kv.m.get(k)); dev.until = Math.floor(Date.now() / 1000) - 1; kv.m.set(k, JSON.stringify(dev)); assert.equal((await go('open', {})).body.linked, false);
});
test('many asks from one network are stopped', async () => {
  const { go } = await world(); let last;
  for (let i = 0; i < 21; i++) last = await go('open', {}, { app: String(i).padEnd(43, 'q') });
  assert.equal(last.status, 429);
});
test('with the lock on, the Windows app shows no sign-in while it waits; the phone keeps its own', async () => {
  const { env, d, kv } = await world(); kv.m.set('door:mode', 'on');
  const page = async (extra) => (await d.fetch(new Request(SITE + '/chart.html', { headers: { Accept: 'text/html', 'X-JH-App': PC, ...extra } }), env)).text();
  const win = await page({ Cookie: '__Secure-jh_kind=windows' });
  assert.match(win, /on your phone/); assert.doesNotMatch(win, /Google|password|door\.js|Sign in/i); assert.match(await page({}), /door\.js/);
});
test('only the door can ask the data proxy for a sign-in, and only for the owner', async () => {
  const { ownerSession } = await import(asData(read('justhodl-data-proxy', 'owner-session.js')));
  const U = '11111111-2222-3333-4444-555555555555', calls = [], env = { SUPABASE_URL: 'https://x.supabase.co', SUPABASE_SERVICE_KEY: 'svc' };
  const o = { key: 'K', same: (a, b) => a === b, ownerBinding: async () => ({ emails: ['o@example.test'], uids: [] }), fetcher: async (u, i) => { calls.push([u, i.body]); if (u.includes('/admin/users/')) return Response.json({ id: U, email: u.endsWith('5') ? 'O@example.test' : 'a@b.c' }); if (u.endsWith('generate_link')) return Response.json({ hashed_token: 'h' }); return Response.json({ access_token: 'a', refresh_token: 'r', expires_in: 3600, user: { id: U } }); } };
  const go = (uid, key = 'K', method = 'POST') => ownerSession(new Request('https://p/owner-session', { method, headers: { 'X-JH-Door': key }, body: method === 'POST' ? JSON.stringify({ uid }) : undefined }), env, o);
  assert.equal((await go(U, 'nope')).status, 404); assert.equal((await go(U, '')).status, 404); assert.equal((await go(U, 'K', 'GET')).status, 405); assert.equal(calls.length, 0);
  assert.equal((await go('11111111-2222-3333-4444-555555555556')).status, 403); assert.equal((await go('../x')).status, 403);
  assert.ok(!calls.some((c) => c[0].endsWith('generate_link')), 'nobody else gets a link');
  const r = await go(U); assert.equal(r.status, 200); const j = await r.json(); assert.equal(j.user.id, U); assert.ok(j.expires_at > 0); assert.equal((await go('code')).status, 200);
  assert.match(read('justhodl-data-proxy', 'index.js'), /url\.pathname === '\/owner-session'\) return ownerSession/);
  const hash = (s) => crypto.createHash('sha256').update(s).digest('hex'), H = require('./helpers/worker-userstore-preservation.cjs'), t = require('./fixtures/worker-owner-session/transition.json'), raw = read('justhodl-data-proxy', 'index.js');
  assert.equal(hash(H.peelSavedCopies(raw, t.path)), t.after_sha256); assert.equal(hash(H.peelOwnerSession(raw, t.path)), t.before_sha256);
});
test('the tap counts at once even while the store still says no, and the phone hears when the computer has it', async () => {
  const { go, cookie, kv } = await world(), a = await go('open', {}), m = new Map();
  globalThis.caches = { default: { match: async (r) => (m.has(r.url) ? new Response(m.get(r.url)) : undefined), put: async (r, v) => { m.set(r.url, await v.text()); } } };
  try {
    const old = kv.get.bind(kv); kv.get = async (k) => (k.startsWith('door:device:') ? null : old(k));            // a stale "no" near him
    const said = await go('answer', { number: a.body.number }, { app: PHONE, cookie }); assert.equal(said.status, 200); assert.match(said.body.id, /^[A-Za-z0-9_-]{16}$/);
    assert.equal((await go('connected', { id: said.body.id }, { app: PHONE, cookie })).body.connected, false, 'not before the computer asked');
    assert.equal((await go('connected', { id: said.body.id }, { app: OTHER })).status, 401);
    const b = await go('open', { session: true }); assert.equal(b.body.linked, true); assert.equal(b.body.session.access_token, 'a');
    assert.equal((await go('open', {}, { app: OTHER, ip: '9.9.9.9' })).body.linked, false, 'only that computer');
    assert.equal((await go('connected', { id: said.body.id }, { app: PHONE, cookie })).body.connected, true);
    kv.get = old; kv.m.set('door:epoch', '5'); globalThis.__jhDoor = undefined;
    assert.equal((await go('open', {})).body.linked, false, 'signing out everywhere forgets it, the quick copy too');
  } finally { delete globalThis.caches; }
});
