'use strict';
// boom-signs.html + jh-boom-signs.js in a small fake page, on documents scripts/boom_signs/fake.py made from invented companies and prices.
// Khalid, 2026-12-30: "engines and pages that would give us and edge and intel to predict which stocks would.boom"; "more signs of industries booms and busts".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'boom-signs.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-boom-signs.js'), 'utf8');
const FIX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/boom-signs/page.json.gz'))));

function el(id) { let html = ''; const a = {}; return { id, value: '', hidden: false, style: {}, options: [], clientWidth: 700, clientHeight: 300, seen: 0, textContent: '', scrollIntoView() { this.seen++; }, querySelectorAll() { return []; }, querySelector() { return null; }, addEventListener() {}, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); if (id === 'bs-pick') this.options = html.match(/<option/g) || []; }, setAttribute(k, v) { a[k] = String(v); }, getAttribute(k) { return a[k] == null ? null : a[k]; }, getBoundingClientRect() { return { left: 0, top: 0, right: 700, bottom: 300, width: 700, height: 300 }; } }; }
async function render(change, hash) {
  const f = JSON.parse(JSON.stringify(FIX)), els = {}; if (change) change(f);
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const location = { hash: hash || '' }, window = { addEventListener() {}, innerWidth: 1440, innerHeight: 900, location };
  const ctx = { window, document, location, history: { replaceState() {} }, Math, JSON, Date, Object, String, Promise, console, isFinite, encodeURIComponent, decodeURIComponent, setTimeout, clearTimeout, fetch: (u) => { const d = f[u.split('?')[0].slice(1)]; return Promise.resolve({ ok: !!d, status: d ? 200 : 404, json: () => Promise.resolve(d) }); } };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  const wait = async () => { for (let i = 0; i < 40; i++) await new Promise((r) => setImmediate(r)); };
  await wait();
  const press = async (id, k) => { els[id].onclick({ target: { closest: (s) => (s === '[data-k]' ? { getAttribute: () => String(k) } : null) } }); await wait(); };
  return { els, f, press, wait, J: window.JHBoomSigns, ready: document.documentElement.getAttribute('data-bs-ready') };
}
const count = (s, re) => (s.match(re) || []).length;
const clean = (els) => { for (const id of Object.keys(els)) assert.doesNotMatch(els[id].innerHTML + els[id].textContent, /undefined|NaN|null|\[object|Infinity/, id); };
const D = FIX['data/boom-signs.json'];

test('the page holds every element the script fills, stays black, keeps its own order and names no private store', () => {
  for (const m of JS.matchAll(/(?:\$|chips|keys|lines|bars|box)\('([a-z0-9-]+)'/g)) if (!/-$/.test(m[1])) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /html,body\{background:#000!important\}/); assert.match(PAGE, /data-jh-own-order/);
  assert.doesNotMatch(PAGE + JS, /sharadar-bank|boom-signs-bank/);
});

test('the S&P 500 is first in every list, and booms and busts get the same room', async () => {
  const { els, ready } = await render(); assert.equal(ready, '1');
  for (const id of ['bs-all', 'bs-best', 'bs-worst']) assert.match(els[id].innerHTML.split('<tbody>')[1].split('</th>')[0], /S&amp;P 500/, id);
  const [, up, dn] = els['bs-top'].innerHTML.split('<div class="bs-card">'); assert.match(up, /Signs of a boom/); assert.match(dn, /Signs of a bust/);
  assert.equal(count(up, /<tr data-s/g), 8); assert.equal(count(dn, /<tr data-s/g), 8); assert.match(up, /S&amp;P 500/); assert.match(dn, /S&amp;P 500/);
  clean(els);
});

test('every order of the industry table sorts by what it says and shows all on request', async () => {
  const { els, press } = await render();
  const scores = () => els['bs-all'].innerHTML.split('<tr data-s=').slice(1).map((r) => +/<td class="h"><i[^>]*>(\d+)</.exec(r)[1]);
  let s = scores(); assert.equal(s.length, 25); assert.ok(s.every((x, i) => !i || x <= s[i - 1]));
  await press('bs-sort', 'w'); s = scores(); assert.ok(s.every((x, i) => !i || x >= s[i - 1]));
  for (const k of ['up', 'down', 'orders', 'price', 'room', 'customers', 'm6', 's']) { await press('bs-sort', k); clean(els); }
  els['bs-all-more'].onclick(); assert.equal(scores().length, D.industries.length);
});

test('every industry and every metal opens without a gap in the words', async () => {
  const { els, press } = await render();
  for (const x of D.industries) { els['bs-pick'].value = x.n; els['bs-pick'].onchange(); assert.match(els['bs-one-sub'].textContent, new RegExp('score ' + x.s + ' of 100')); clean(els); }
  for (const x of D.metals) { await press('bs-m-pick', x.n); assert.equal(count(els['bs-m-svg'].innerHTML, /<path /g), 2, x.n); clean(els); }
  assert.equal(count(els['bs-metals'].innerHTML, /<tr data-m/g), 13);
});

test('the test says what is luck and what is not from the numbers themselves', async () => {
  const set = (t, y) => (f) => { for (const b of [f['data/boom-signs.json'].test.best.since, f['data/boom-signs/record.json'].own.since.best]) { b.t = t; b.year = y; b.sp = 0.137; } };
  const a = await render(set(1.6, 0.18)); assert.match(a.els['bs-read'].innerHTML, /could still be luck/); assert.match(a.els['bs-facts'].innerHTML, /18\.0% a year<\/b><br>S&amp;P 500 13\.7%; could still be luck/);
  const b = await render(set(2.7, 0.2)); assert.match(b.els['bs-facts'].innerHTML, /20\.0% a year<\/b><br>S&amp;P 500 13\.7%; very unlikely to be luck/); assert.doesNotMatch(b.els['bs-read'].innerHTML, /luck/);
  const c = await render(set(0.2, 0.1)); assert.match(c.els['bs-read'].innerHTML, /no better than the S&amp;P 500/);
});

test('signs that count and signs that do not are both listed, with their own records', async () => {
  const { els, press, f } = await render(), r = f['data/boom-signs/record.json'], on = r.signs.filter((x) => x.on).length, rows = () => count(els['bs-signs'].innerHTML.split('<tbody>')[1], /<tr/g);
  assert.equal(rows(), on); await press('bs-g-pick', 'off'); assert.equal(rows(), r.signs.length - on); await press('bs-g-pick', 'all'); assert.equal(rows(), r.signs.length); clean(els);
});

test('a link opens an industry, and without its documents the page says so', async () => {
  const n = D.industries[5].n, a = await render(null, '#i=' + encodeURIComponent(n)); assert.equal(a.els['bs-pick'].value, n);
  const b = await render((f) => { delete f['data/boom-signs.json']; }); assert.notEqual(b.ready, '1'); assert.match(b.els['bs-status'].textContent, /[a-z]{4}/);
  const c = await render((f) => { delete f['data/boom-signs/history.json']; delete f['data/boom-signs/metals.json']; }); assert.equal(c.ready, '1'); clean(c.els);
});
