'use strict';
// The Windows app has no sign-in (Khalid, 2026-12-25): "Removevthe signin on sharadar from within my app. The desktop app
// shouldnt have no sign in bcs you are just complicating stuff".
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('node:fs'), path = require('node:path'), vm = require('node:vm');
const read = (f) => fs.readFileSync(path.join(__dirname, '..', f), 'utf8');

function auth(app, user) {
  let asked = 0; const slot = { innerHTML: '', querySelector: () => ({ addEventListener() {}, classList: { toggle() {} } }) }, made = [];
  const w = { JUSTHODL_AUTH_CONFIG: { enabled: true, supabaseUrl: 'https://x.supabase.co', supabaseAnonKey: 'k' }, location: { href: 'https://justhodl.ai/sharadar.html' }, supabase: { createClient: () => ({ auth: { getSession: async () => ({ data: { session: user ? { user } : null } }), onAuthStateChange() {} } }) }, ...(app ? { jhDesktop: { link: () => asked++ } } : {}) };
  const document = { getElementById: () => null, querySelector: (s) => (s === '[data-auth-slot]' ? slot : null), querySelectorAll: () => [slot], createElement: () => { const e = { style: {}, classList: { add() {} }, setAttribute() {}, querySelector: () => ({ addEventListener() {}, style: {} }), addEventListener() {} }; made.push(e); return e; }, head: { appendChild() {} }, body: { appendChild() {} } };
  w.window = w; vm.runInNewContext(read('auth.js'), { window: w, document, localStorage: { getItem: () => null, setItem() {} }, console, setTimeout, clearTimeout });
  return { a: w.JustHodlAuth, slot, asked: () => asked };
}
test('in the app there is no sign-in button; a page that needs the owner asks the app instead', async () => {
  const { a, slot, asked } = auth(true); await a.init();
  assert.equal(slot.innerHTML, ''); a.openSignIn(); assert.equal(asked(), 1);
  const web = auth(false); await web.a.init(); assert.match(web.slot.innerHTML, /Sign In/); assert.equal(web.asked(), 0);
});
test('once the computer is allowed the pages are his, with nothing to sign out of in the app', async () => {
  const { a, slot } = auth(true, { id: 'u1', email: 'o@example.test' }); await a.init();
  assert.equal(a.getUser().id, 'u1'); assert.doesNotMatch(slot.innerHTML, /Sign Out/);
  const web = auth(false, { id: 'u1', email: 'o@example.test' }); await web.a.init(); assert.match(web.slot.innerHTML, /Sign Out/);
});
test('Sharadar, the drawer and the first page show no sign-in in the app', () => {
  const S = read('jh-sharadar.js'); assert.match(S, /win\.top\.jhDesktop[^\n]*\) LOCK = "[^\n]*Allow this computer once/); assert.doesNotMatch(read('sharadar.html').match(/class="subtitle">[^<]*/)[0], /sign/i);
  assert.match(read('jh-nav-drawer.js'), /if \(app && !t\) \{ el\.innerHTML = ""; return; \}/); assert.match(read('jh-landing.js'), /function start\(\) \{\s*if \(inApp\(\)\) return;/);
});
test('the first time his account opens in the app no watchlist is lost', () => {
  const src = read('jh-tv-watchlist.js'), join = vm.runInNewContext('(' + /function joinLists[\s\S]*?\n  \}\n/.exec(src)[0].trim() + ')');
  const L = (id, name, items) => ({ id, name, items }), account = { v: 1, lists: { a: L('a', 'Main', ['SPY']), b: L('b', 'Rates', ['US10Y']) }, order: ['a', 'b'], stars: ['a'] };
  const here = { v: 1, updated: 200, lists: { c: L('c', 'main', ['SPY', 'QQQ']), d: L('d', 'Gold', ['GLD']) }, order: ['c', 'd'], stars: ['d'] };
  const newer = join(account, 100, here); assert.equal(Object.values(newer.doc.lists).map((l) => l.name).join(), 'main,Gold,Rates'); assert.equal(newer.doc.lists.c.items.length, 2); assert.equal(newer.changed, true);
  const older = join(account, 300, here); assert.equal(Object.values(older.doc.lists).map((l) => l.name).join(), 'Main,Rates,Gold'); assert.equal(older.doc.stars.join(), 'a,d');
  const empty = join(account, 1, { v: 1, updated: 999, lists: {} }); assert.equal(empty.doc, account); assert.ok(!empty.changed, 'a new computer never empties the account');
});
test('a page inside the chart window knows the app too, and one without a user asks it for a sign-in', async () => {
  const run = async (top, keys = {}) => {
    const w = { JUSTHODL_AUTH_CONFIG: { enabled: true, supabaseUrl: 'https://x.supabase.co', supabaseAnonKey: 'k' }, location: { href: 'https://justhodl.ai/sharadar.html' }, top,
      supabase: { createClient: () => ({ auth: { getSession: async () => ({ data: { session: null } }), onAuthStateChange() {} } }) } };
    w.window = w; const el = () => ({ style: {}, classList: { add() {} }, setAttribute() {}, appendChild() {}, querySelector: () => ({ addEventListener() {} }) });
    const document = { getElementById: () => null, querySelector: () => ({}), querySelectorAll: () => [], createElement: el, head: el(), body: el() };
    const localStorage = Object.assign(Object.create({ getItem: () => null, setItem() {} }), keys);
    vm.runInNewContext(read('auth.js'), { window: w, document, localStorage, console, setTimeout, clearTimeout }); await w.JustHodlAuth.init(); w.JustHodlAuth.openSignIn(); return w;
  };
  let asked = 0, none = 0; const d = { link: () => { asked++; }, noSession: () => { none++; } };
  await run({ jhDesktop: d }); assert.equal(asked, 1); assert.equal(none, 1);
  await run({ jhDesktop: d }, { 'sb-abc-auth-token': '{}' }); assert.equal(none, 1, 'a kept sign-in is renewed first');
});
test('the browser keeps no old copy of a script whose address does not name its content', async () => {
  const on = {}, kept = new Map(), asked = [], put = (r, v) => { kept.set(r.url, v); return Promise.resolve(); };
  vm.runInNewContext(read('service-worker.js'), { self: { addEventListener: (k, f) => { on[k] = f; }, location: { origin: 'https://justhodl.ai' } }, URL, Response, Promise,
    caches: { open: async () => ({ match: async (r) => kept.get(r.url), put }) }, fetch: async (r, o) => { asked.push([r.url, o && o.cache]); return new Response('new'); } });
  const get = async (path) => { let p; const url = 'https://justhodl.ai' + path; on.fetch({ request: { url, method: 'GET', mode: 'no-cors', headers: { get: () => '*/*' } }, respondWith: (x) => { p = x; } }); return (await p).text(); };
  for (const p of ['/auth.js?v=20260909', '/auth.js', '/a.js?v=d35cea03']) kept.set('https://justhodl.ai' + p, new Response('old'));
  assert.equal(await get('/auth.js?v=20260909'), 'new'); assert.equal(await get('/auth.js'), 'new'); assert.equal(asked[0][1], 'no-cache');
  assert.equal(await get('/a.js?v=d35cea03'), 'old', 'an address that names its content is safe to keep');
});
