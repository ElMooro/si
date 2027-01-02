'use strict';
// The sign-in door (Khalid, 2026-12-23: "Yes, add a sign-in"; 2026-11-29: "i dont wanna get locked out of it").
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm'), { pathToFileURL } = require('node:url');
const W = path.join(__dirname, '../cloudflare/workers');
const read = (w, f) => fs.readFileSync(path.join(W, w, 'src', f), 'utf8');
// The Worker's modules import each other by "./x.js": loaded here as one chain of data: modules.
const asData = (s) => 'data:text/javascript;base64,' + Buffer.from(s).toString('base64');
function load(worker) {
  let s = read(worker, 'index.js');
  const linkJs = read(worker, 'link.js').replace("'./door-pass.js'", `'${asData(read(worker, 'door-pass.js'))}'`);
  s = s.replace("'./link.js'", `'${asData(linkJs)}'`);
  for (const f of ['door-pass.js', 'shim.js', 'page.js', 'names.js']) s = s.replace(`'./${f}'`, `'${asData(read(worker, f))}'`);
  return import(asData(s));
}
const pass = () => import(asData(read('justhodl-door', 'door-pass.js')));
const ADMIN = 'test-admin-secret-0123456789', OWNER = 'owner@example.test', SITE = 'https://justhodl.ai';
class KV { constructor(o) { this.m = new Map(Object.entries(o || {})); } async get(k) { return this.m.has(k) ? this.m.get(k) : null; } async put(k, v) { this.m.set(k, String(v)); } async delete(k) { this.m.delete(k); } }
const env = (kv) => ({ ADMIN_TOKEN: ADMIN, DOOR_OWNER: OWNER, SUPABASE_URL: 'https://x.supabase.co', SUPABASE_ANON_KEY: 'k', USER_DATA: new KV(kv), DATA_PROXY: { fetch: async (r) => new Response(r.url + '|' + (r.headers.get('X-JH-Door') ? 'vouched' : 'bare') + '|' + r.headers.get('Cookie')) }, AI_PROXY: { fetch: async (r) => new Response(r.url + '|' + r.headers.get('Origin')) } });
globalThis.HTMLRewriter = globalThis.HTMLRewriter || class { on(s, h) { if (s === 'head') this.h = h; return this; } transform(r) { let put = ''; this.h.element({ prepend: (t) => { put = t; } }); return new Response(r.body.pipeThrough(new TransformStream({ transform(c, k) { k.enqueue(new TextEncoder().encode(new TextDecoder().decode(c).replace('<head>', '<head>' + put))); } })), r); } };
const USERS = { ['owner'.padEnd(24, 'a')]: { id: 'u1', email: OWNER, email_confirmed_at: 'x' }, ['guest'.padEnd(24, 'a')]: { id: 'u2', email: 'a@b.c', email_confirmed_at: 'x' }, ['loose'.padEnd(24, 'a')]: { id: 'u3', email: OWNER } };
function world(t, { signInDown = false, mails = [] } = {}) {
  const real = globalThis.fetch;
  globalThis.fetch = async (input, init) => {
    const url = String(input.url || input), h = new Headers((init && init.headers) || input.headers);
    if (url.includes('supabase.co')) { if (signInDown) return new Response('', { status: 522 }); const u = USERS[h.get('Authorization').slice(7)]; return u ? Response.json(u) : new Response('{}', { status: 401 }); }
    if (url.includes('relayrelay')) { mails.push(JSON.parse(init.body)); return Response.json({ ok: true }); }
    return new Response('<html><head></head><body>desk</body></html>', { headers: { 'Content-Type': 'text/html', ETag: 'W/"p"' } });
  };
  globalThis.__jhDoor = undefined;
  t.after(() => { globalThis.fetch = real; });
}
const APP = { 'X-JH-App': 'k'.repeat(43) };                               // what the installed app sends
const nav = (p, h) => new Request(SITE + p, { headers: { Accept: 'text/html', ...APP, ...(h || {}) } });
const post = (p, b, h) => new Request(SITE + '/_door/' + p, { method: 'POST', body: JSON.stringify(b || {}), headers: { Origin: SITE, ...APP, ...(h || {}) } });

test('every Worker carries the same door', () => {
  const one = read('justhodl-door', 'door-pass.js');
  for (const w of ['justhodl-data-proxy', 'justhodl-ai-proxy']) assert.equal(read(w, 'door-pass.js'), one, w);
  for (const w of ['justhodl-data-proxy', 'justhodl-ai-proxy']) assert.match(read(w, 'index.js'), /const shut = await doorCheck\(request, env, ctx, \{ name:/, w + ' asks');
});

test('off changes nothing; on shows the app the sign-in page until somebody signed in and gives no data, script or page away', async (t) => {
  world(t); const door = (await load('justhodl-door')).default, e = env({ 'door:mode': 'off' });
  assert.equal(await (await door.fetch(nav('/chart.html'), e)).text(), '<html><head></head><body>desk</body></html>');
  globalThis.__jhDoor = undefined; e.USER_DATA.m.set('door:mode', 'on');
  const page = await door.fetch(nav('/chart.html'), e), text = await page.text();
  assert.equal(page.status, 401); assert.match(text, /\/_door\/door\.js/); assert.ok(!text.includes('desk')); assert.match(page.headers.get('Cache-Control'), /no-store/);
  for (const p of ['/jh-chart.js', '/build-manifest.json', '/_door/p/data/x.json', '/_door/b/data/x.json']) assert.equal((await door.fetch(new Request(SITE + p, { headers: APP }), e)).status, 401, p);
  assert.equal((await door.fetch(new Request(SITE + '/jh-landing.js', { headers: APP }), e)).status, 200);
});

test('a browser gets nothing at all, signed in or not', async (t) => {
  world(t); const door = (await load('justhodl-door')).default, e = env({ 'door:mode': 'on' }), p = await pass();
  const Cookie = (await door.fetch(post('session', { access_token: 'owner'.padEnd(24, 'a') }), e)).headers.get('Set-Cookie').split(';')[0];
  for (const extra of [{}, { Cookie }, { Cookie, 'X-JH-App': 'z'.repeat(43) }, { Cookie, 'X-JH-App': 'short' }]) {
    for (const path of ['/', '/chart.html', '/_door/', '/no-such-page']) {
      const r = await door.fetch(new Request(SITE + path, { headers: { Accept: 'text/html', ...extra } }), e), body = await r.text();
      if (/^z/.test(extra['X-JH-App'] || '')) { assert.equal(r.status, path === '/_door/' ? 401 : 401); assert.ok(!body.includes('desk')); continue; }  // another app: its own sign-in page
      assert.equal(r.status, 404, path); assert.ok(!/justhodl|sign|desk|script/i.test(body), 'an empty page'); assert.match(r.headers.get('X-Robots-Tag'), /noindex/);
    }
    for (const path of ['/jh-landing.js', '/jh-chart.js', '/robots.txt', '/_door/shim.js', '/_door/door.js', '/_door/status']) if (!/^z/.test(extra['X-JH-App'] || '')) {
      const r = await door.fetch(new Request(SITE + path, { headers: extra }), e); assert.equal(r.status, 404, path); assert.equal(await r.text(), '');
    }
    globalThis.__jhDoor = undefined;
    const q = await p.doorCheck(new Request(SITE + '/data/x.json', { headers: extra }), e, { waitUntil() {} }); assert.equal(q.status, 401); assert.equal(await q.text(), '');
  }
  // The phone's sign-in comes back in its browser: that one page, which holds no data, stays open.
  assert.equal((await door.fetch(new Request(SITE + '/app-return.html?code=x', { headers: { Accept: 'text/html' } }), e)).status, 200);
  assert.equal((await door.fetch(new Request(SITE + '/app-return.html/chart.html', { headers: { Accept: 'text/html' } }), e)).status, 404);
  const noApp = new Request(SITE + '/_door/session', { method: 'POST', body: JSON.stringify({ access_token: 'owner'.padEnd(24, 'a') }), headers: { Origin: SITE } });
  const r = await door.fetch(noApp, e); assert.equal(r.status, 404); assert.equal(r.headers.get('Set-Cookie'), null, 'no cookie outside the app');
});

test('only the owner\'s own confirmed account is given the cookie, and the cookie opens the site', async (t) => {
  world(t); const door = (await load('justhodl-door')).default, e = env({ 'door:mode': 'on' });
  const ask = (who) => door.fetch(post('session', { access_token: who.padEnd(24, 'a') }), e);
  assert.equal((await ask('guest')).status, 403); assert.equal((await ask('loose')).status, 403); assert.equal((await ask('nobody')).status, 401);
  assert.equal((await door.fetch(post('session', { access_token: 'owner'.padEnd(24, 'a') }, { Origin: 'https://evil.example' }), e)).status, 405);
  const ok = await ask('owner'); assert.equal(ok.status, 200);
  const set = ok.headers.get('Set-Cookie'); assert.match(set, /^__Secure-jh_door=.*; Path=\/; Max-Age=15552000; Secure; HttpOnly; SameSite=Lax$/);
  const Cookie = set.split(';')[0];
  assert.match(await (await door.fetch(nav('/chart.html', { Cookie }), e)).text(), /<head><script src="\/_door\/shim\.js"><\/script>/);
  const both = Cookie + '; __Secure-jh_app=' + 'k'.repeat(43), page = (c) => door.fetch(new Request(SITE + '/chart.html', { headers: { Accept: 'text/html', Cookie: c } }), e);
  assert.match(await (await page(both)).text(), /desk/, 'the app\'s pages say which app it is by its own cookie');
  assert.equal((await page(Cookie + '; __Secure-jh_app=' + 'z'.repeat(43))).status, 401, 'another app has to sign in itself'); assert.equal((await page(Cookie)).status, 404);
  assert.equal(await (await door.fetch(new Request(SITE + '/_door/p/series?id=a', { headers: { Cookie, ...APP } }), e)).text(), 'https://justhodl-data-proxy.raafouis.workers.dev/series?id=a|vouched|null');
  assert.equal(await (await door.fetch(new Request(SITE + '/_door/a/agent/bea', { headers: { Cookie, ...APP } }), e)).text(), 'https://api.justhodl.ai/agent/bea|https://justhodl.ai');
  assert.equal((await door.fetch(new Request(SITE + '/_door/f/' + 'a'.repeat(32) + '/', { headers: { Cookie, ...APP } }), e)).status, 404, 'no relay to an address that is not ours');
  assert.equal((await door.fetch(nav('/', { Cookie: Cookie.slice(0, -3) + 'abc' }), e)).status, 401);
  globalThis.__jhDoor = undefined; e.USER_DATA.m.set('door:epoch', '1');
  assert.equal((await door.fetch(nav('/', { Cookie }), e)).status, 401, 'signing out everywhere');
});

test('with the sign-in service down an e-mailed code still opens the site, once', async (t) => {
  const mails = []; world(t, { signInDown: true, mails }); const door = (await load('justhodl-door')).default, e = env({ 'door:mode': 'on', 'door:relay': 'https://relayrelayrelay.lambda-url.us-east-1.on.aws/' });
  assert.equal((await door.fetch(post('session', { access_token: 'owner'.padEnd(24, 'a') }), e)).status, 503);
  const { id } = await (await door.fetch(post('code/send'), e)).json(), code = mails[0].code.replace('-', '');
  assert.match(mails[0].code, /^[A-Z2-9]{4}-[A-Z2-9]{4}$/); assert.ok(![...e.USER_DATA.m.values()].some((v) => v.includes(code)), 'the code itself is not kept');
  assert.equal((await door.fetch(post('code/check', { id, code: 'AAAAAAAA' }), e)).status, 401);
  const ok = await door.fetch(post('code/check', { id, code }), e); assert.equal(ok.status, 200);
  assert.equal((await door.fetch(nav('/', { Cookie: ok.headers.get('Set-Cookie').split(';')[0] }), e)).status, 200);
  assert.equal((await door.fetch(post('code/check', { id, code }), e)).status, 401);
  let last; for (let i = 0; i < 7; i++) last = await door.fetch(post('code/send'), e); assert.equal(last.status, 429);
});

test('the code our own test writes for its pretend phone gives an hour and no power to allow a computer', async (t) => {
  world(t); const door = (await load('justhodl-door')).default, e = env({ 'door:mode': 'on' }), p = await pass(), id = '11111111-2222-3333-4444-555555555555';
  e.USER_DATA.m.set('door:code:' + id, await p.sign('code:' + id + ':ABCDEFGH', (await p.doorKeys(e)).key) + '.proof');
  const r = await door.fetch(post('code/check', { id, code: 'ABCDEFGH' }), e), set = r.headers.get('Set-Cookie'); assert.match(set, /Max-Age=3600;/);
  const Cookie = set.split(';')[0]; assert.equal((await door.fetch(nav('/', { Cookie }), e)).status, 200);
  assert.equal((await door.fetch(post('link/waiting', {}, { Cookie }), e)).status, 401);
});

test('a fault in the door never opens it', async (t) => {
  world(t); const door = (await load('justhodl-door')).default;
  assert.equal((await door.fetch(nav('/', { Cookie: '__Secure-jh_door=%' }), env({ 'door:mode': 'on' }))).status, 401);
  globalThis.__jhDoor = undefined;
  const broken = env(); Object.defineProperty(broken, 'USER_DATA', { get() { throw new Error('gone'); } });
  assert.equal((await door.fetch(nav('/'), broken)).status, 503);
});

test('a switch that is missing or cannot be read counts as on', async () => {
  const p = await pass(), ctx = { waitUntil() {} }, ask = (e) => { globalThis.__jhDoor = undefined; return p.doorCheck(new Request('https://justhodl-data-proxy.raafouis.workers.dev/data/x.json'), e, ctx); };
  assert.equal((await ask(env())).status, 401);
  const down = env(); down.USER_DATA.get = async () => { throw new Error('down'); };
  assert.equal((await ask(down)).status, 401);
});

test('the pass and the service role are let through; watching refuses nobody', async () => {
  const p = await pass(), e = env(), k = await p.doorKeys(e), ctx = { waitUntil() {} };
  const ask = async (mode, headers) => { globalThis.__jhDoor = undefined; e.USER_DATA.m.set('door:mode', mode); return p.doorCheck(new Request('https://justhodl-data-proxy.raafouis.workers.dev/data/x.json', { headers }), e, ctx); };
  assert.equal((await ask('on', {})).status, 401);
  for (const h of [{ 'X-JH-Pass': k.pass }, { 'X-JH-Door': k.key }, { 'X-JH-Service-Token': ADMIN }]) assert.equal(await ask('on', h), null);
  assert.equal((await ask('on', { 'X-JH-Pass': k.key })).status, 401);
  assert.equal(await ask('watch', {}), null); assert.equal(await ask('off', {}), null);
  assert.equal((await ask('off', { 'X-JH-Rehearse': k.pass })).status, 401); assert.equal(await ask('off', { 'X-JH-Rehearse': 'x' }), null);
  assert.equal(new Set([k.key, k.pass, k.bucket]).size, 3); assert.equal(k.second, null);
});

test('the phone app gets its own updates without a sign-in, and nothing beside them', async (t) => {
  world(t); const door = (await load('justhodl-door')).default, e = env({ 'door:mode': 'on' }), go = (p, h = APP) => { globalThis.__jhDoor = undefined; return door.fetch(new Request(SITE + p, { headers: h }), e); };
  for (const p of ['latest.json', 'ui-31.json']) assert.equal((await go('/_door/b/data/desktop/phone/' + p)).status, 200, p);
  for (const p of ['/_door/b/data/desktop/phone/../../report.json', '/_door/b/data/desktop/phone/x.json', '/_door/b/data/report.json', '/_door/b/data/desktop/phone/latest.json?versionId=1', '/_door/p/data/desktop/phone/latest.json']) assert.equal((await go(p)).status, 401, p);
  assert.equal((await go('/_door/b/data/desktop/phone/latest.json', {})).status, 404, 'a browser still gets nothing');
});

test('while the secret is being changed both are known, the second is counted, and nothing it opened stays open after', async (t) => {
  world(t); const door = (await load('justhodl-door')).default, p = await pass(), NEW = 'the-new-secret-9876543210', app = 'k'.repeat(43), mark = await p.appMark(app);
  const only = (tok, kv) => ({ ...env(kv), ADMIN_TOKEN: tok }), on = { 'door:mode': 'on' };
  const oldEnv = only(ADMIN, on), both = { ...only(NEW, on), ADMIN_TOKEN_2: ADMIN }, after = only(NEW, on);
  const o = await p.doorKeys(oldEnv), oldOf = { ...o }, n = { ...(await p.doorKeys(after)) }, given = { ...(await p.doorKeys(both)) };
  assert.equal(given.key, n.key); assert.equal(given.second.key, oldOf.key); assert.notEqual(n.key, oldOf.key);
  const ctx = { waitUntil() {} }, ask = (e, headers) => { globalThis.__jhDoor = undefined; return p.doorCheck(new Request('https://justhodl-data-proxy.raafouis.workers.dev/data/x.json', { headers }), e, ctx, { name: 'data' }); };
  const sets = (k, tok) => [{ 'X-JH-Pass': k.pass }, { 'X-JH-Door': k.key }, { 'X-JH-Service-Token': tok }];
  globalThis.__jhDoorSecond = undefined;
  for (const h of [...sets(oldOf, ADMIN), ...sets(n, NEW)]) assert.equal(await ask(both, h), null);
  const kept = JSON.parse([...both.USER_DATA.m].find(([k]) => k.startsWith('door:second:data:'))[1]);
  assert.ok(Object.keys(kept.n).every((k) => /^(pass|door|service) \|/.test(k))); assert.ok(!JSON.stringify([...both.USER_DATA.m]).includes(oldOf.pass), 'no value is written');
  for (const h of sets(oldOf, ADMIN)) assert.equal((await ask(after, h)).status, 401, 'the old one opens nothing once it is off');
  for (const h of sets(n, NEW)) assert.equal(await ask(after, h), null);
  assert.equal((await ask({ ...after, USER_DATA: new KV({ 'door:mode': 'off' }) }, { 'X-JH-Rehearse': oldOf.pass })), null);
  // A device's cookie signed with the old one: read by both, signed again only for a device that was named.
  await p.doorKeys(oldEnv); const c = p.COOKIE + '=' + await p.mint(oldEnv, { uid: 'u1', app, days: 100 });
  const see = (e, path = '/chart.html', extra = {}) => { globalThis.__jhDoor = undefined; return door.fetch(nav(path, { Cookie: c, ...extra }), e, ctx); };
  const plain = await see(both); assert.equal(plain.status, 200); assert.equal(plain.headers.get('Set-Cookie'), null, 'a stranger with the old secret gets nothing that lasts');
  globalThis.__jhDoor = undefined;
  assert.equal((await door.fetch(post('link/waiting', {}, { Cookie: c }), both, ctx)).status, 401, 'and allows no computer');
  both.USER_DATA.m.set('door:carry:' + mark, '1');
  for (const path of ['/chart.html', '/_door/status', '/_door/p/data/x.json']) {
    const r = await see(both, path); assert.equal(r.status, 200, path);
    const again = r.headers.get('Set-Cookie'); assert.match(again, /Max-Age=(86[34]\d{4}), |Max-Age=86[34]\d{4};/, path);
    assert.equal((await see(after, path, { Cookie: again.split(';')[0] })).status, 200, 'the new cookie holds after the old secret is off');
  }
  assert.equal((await see(after)).status, 401);
});

test('a call of ours that an engine refuses with one secret is asked once more with the other', async (t) => {
  const real = globalThis.fetch, p = await pass(), e = { ...env(), ADMIN_TOKEN: 'one-secret-000000000', ADMIN_TOKEN_2: 'two-secret-000000000' }, asked = [];
  t.after(() => { globalThis.fetch = real; });
  let knows = 'two-secret-000000000';
  globalThis.fetch = async (u, i) => { const h = new Headers(i && i.headers); asked.push(h); return new Response('', { status: h.get('X-JH-Service-Token') === knows ? 200 : 401 }); };
  await p.openBucket(e); const E = 'https://' + 'a'.repeat(32) + '.lambda-url.us-east-1.on.aws/', go = (u, h, body) => globalThis.fetch(u, { method: 'POST', headers: h, body });
  assert.equal((await go(E, { 'X-JH-Service-Token': e.ADMIN_TOKEN }, '{}')).status, 200); assert.equal(asked.length, 2);
  asked.length = 0; assert.equal((await go(E, { 'X-JH-Service-Token': 'somebody-else' }, '{}')).status, 401); assert.equal(asked.length, 1);
  asked.length = 0; assert.equal((await go('https://example.com/', { 'X-JH-Service-Token': e.ADMIN_TOKEN }, '{}')).status, 401); assert.equal(asked.length, 1, 'nobody else is ever given the other');
  const k = await p.doorKeys(e); asked.length = 0; await globalThis.fetch('https://' + [...p.ENGINES][0] + '.lambda-url.us-east-1.on.aws/');
  assert.equal(asked[0].get('X-JH-Door'), k.key); assert.equal(asked[0].get('X-JH-Pass'), k.second.pass);
});

test('the page script sends our own addresses through the door and leaves everyone else\'s alone', async () => {
  const { SHIM } = await import(asData(read('justhodl-door', 'shim.js'))), calls = [];
  class Req { constructor(u, o) { this.url = u && u.url && !o ? u.url : (u.url || u); this.credentials = (o && o.credentials) || u.credentials || 'same-origin'; } }
  const win = { fetch(u, o) { calls.push([u.url || u, (o && o.credentials) || u.credentials]); }, addEventListener() {} };
  class WS { constructor(u) { this.u = u; } }
  const ctx = vm.createContext(Object.assign(win, { window: win, location: { origin: SITE, href: SITE + '/a.html' }, document: { baseURI: SITE + '/a.html', addEventListener() {} }, navigator: {}, URL, Request: Req, Object, WebSocket: WS }));
  vm.runInContext(SHIM, ctx); const to = ctx.__jhDoor.to;
  assert.equal(to('https://justhodl-data-proxy.raafouis.workers.dev/series?id=a:b&x=1'), SITE + '/_door/p/series?id=a:b&x=1');
  assert.equal(to('wss://justhodl-data-proxy.raafouis.workers.dev/stream'), 'wss://justhodl.ai/_door/p/stream');
  assert.equal(to('https://api.justhodl.ai'), SITE + '/_door/a/'); assert.equal(to('https://www.justhodl.ai/a.html'), SITE + '/a.html'); assert.equal(to('https://api.justhodl.ai?x=1'), SITE + '/_door/a/?x=1');
  for (const b of ['https://justhodl-dashboard-live.s3.amazonaws.com/screener/data.json', 'https://justhodl-dashboard-live.s3.us-east-1.amazonaws.com/screener/data.json', 'https://s3.amazonaws.com/justhodl-dashboard-live/screener/data.json']) assert.equal(to(b), SITE + '/_door/b/screener/data.json');
  assert.equal(to('https://6nkrwmk2ntjx54okqvtzokosb40whvfb.lambda-url.us-east-1.on.aws/?ticker=A'), SITE + '/_door/f/6nkrwmk2ntjx54okqvtzokosb40whvfb/?ticker=A');
  for (const o of ['https://cdn.jsdelivr.net/x.js', '/data/x.json', 'data/x.json', 'https://justhodl-data-proxy.raafouis.workers.dev.evil.example/x', 'https://x.supabase.co/auth']) assert.equal(to(o), null, o);
  ctx.fetch('/data/x.json', { credentials: 'omit' }); ctx.fetch('https://elsewhere.example/x', { credentials: 'omit' }); ctx.fetch('https://justhodl-data-proxy.raafouis.workers.dev/quotes');
  assert.deepEqual(calls, [['/data/x.json', 'same-origin'], ['https://elsewhere.example/x', 'omit'], [SITE + '/_door/p/quotes', undefined]]);
  assert.equal(new ctx.WebSocket('wss://justhodl-data-proxy.raafouis.workers.dev/stream').u, 'wss://justhodl.ai/_door/p/stream');
});

test('files a page names in its markup come through the door too, and nobody else\'s do', () => {
  const src = read('justhodl-door', 'index.js'), part = src.slice(src.indexOf('const PLACES'), src.indexOf('// The page from the site')).replace('export ', '');
  const through = new Function(part + '; return through;')();
  assert.equal(through('https://justhodl-data-proxy.raafouis.workers.dev/data/lightweight-charts.js'), '/_door/p/data/lightweight-charts.js');
  assert.equal(through('//justhodl-dashboard-live.s3.us-east-1.amazonaws.com/a.png?x=1'), '/_door/b/a.png?x=1');
  assert.equal(through('https://s3.amazonaws.com/justhodl-dashboard-live/a.png'), '/_door/b/a.png');
  for (const u of [null, '', '/a.js', 'https://cdn.example/a.js', 'https://justhodl-data-proxy.raafouis.workers.dev.evil.example/a.js']) assert.equal(through(u), null);
});

test('every engine address a page names is known to the door', () => {
  const root = path.join(__dirname, '..'), hosts = read('justhodl-door', 'door-pass.js'), skip = new Set(['aws', 'tests', 'desktop', 'scripts', 'chrome-extension', 'cloudflare', 'node_modules', '.git', '_site', 'docs', 'config', 'data', 'mobile']);
  const files = fs.readdirSync(root, { withFileTypes: true }).flatMap((d) => d.isDirectory() ? (skip.has(d.name) || d.name.startsWith('.') ? [] : fs.readdirSync(path.join(root, d.name)).map((f) => path.join(d.name, f))) : [d.name]).filter((f) => /\.(html|js)$/.test(f));
  const missing = new Set();
  for (const f of files) for (const m of fs.readFileSync(path.join(root, f), 'utf8').matchAll(/https:\/\/([a-z0-9]{20,64})\.lambda-url/g)) if (!hosts.includes(m[1])) missing.add(m[1] + ' in ' + f);
  assert.deepEqual([...missing], []);
});

test('the names he gives are kept once for all his devices, item by item, and only for him', async (t) => {
  world(t); const door = (await load('justhodl-door')).default, e = env({ 'door:mode': 'on' });
  const Cookie = (await door.fetch(post('session', { access_token: 'owner'.padEnd(24, 'a') }), e)).headers.get('Set-Cookie').split(';')[0];
  const say = (m, h) => door.fetch(post('names', { m }, { Cookie, ...(h || {}) }), e), ask = (h) => door.fetch(new Request(SITE + '/_door/names', { headers: { ...APP, ...(h || {}) } }), e);
  assert.equal((await ask()).status, 401); assert.equal((await door.fetch(post('names', { m: {} }), e)).status, 401); assert.equal((await say({}, { Origin: 'https://evil.example' })).status, 405);
  assert.deepEqual(await (await ask({ Cookie })).json(), { v: 1, m: {} });
  await say({ 't:AMEX:IHI': { n: 'Medical <b>devices</b>', at: 100 }, 'x:1': { n: 'no', at: 5 }, 'l:c:red': { n: 'Danger', at: 100 }, 't:Q': { n: 'later', at: Date.now() + 9e8 } });
  const two = await (await say({ 't:AMEX:IHI': { n: 'older', at: 50 }, 'l:c:red': { n: '', at: 200 } })).json();
  assert.deepEqual(two.m, { 't:AMEX:IHI': { n: 'Medical b devices /b', at: 100 }, 'l:c:red': { n: '', at: 200 } });
  assert.deepEqual(await (await ask({ Cookie })).json(), two);
  assert.equal((await door.fetch(new Request(SITE + '/_door/names', { method: 'POST', body: 'no', headers: { Origin: SITE, ...APP, Cookie } }), e)).status, 400);
  // the marker colors on his chart indicators: the same way, in a slot of their own (2026-12-28)
  assert.equal((await door.fetch(post('tags', { m: {} }), e)).status, 401);
  const tag = { 'l:kh-three': { n: 'yellow', at: 100 } };
  assert.deepEqual((await (await door.fetch(post('tags', { m: tag }, { Cookie }), e)).json()).m, tag);
  assert.deepEqual((await (await door.fetch(new Request(SITE + '/_door/tags', { headers: { ...APP, Cookie } }), e)).json()).m, tag);
  assert.deepEqual(await (await ask({ Cookie })).json(), two);
});
