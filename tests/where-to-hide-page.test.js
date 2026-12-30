'use strict';
// where-to-hide.html + jh-where-to-hide.js in a small fake page, on documents the engine made from invented markets and companies.
// Khalid, 2026-12-30: "where to hide for stocks and etfs and asset classes that are the least volatile and they dump the least during any crisis".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'where-to-hide.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-where-to-hide.js'), 'utf8');
const FIX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/where-to-hide/page.json.gz'))));

function el(id) { let html = ''; const a = {}; return { id, value: '', textContent: '', hidden: false, style: {}, clientWidth: 1200, clientHeight: 340, scrollIntoView() {}, addEventListener(k, f) { this['on_' + k] = f; }, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); }, setAttribute(k, v) { a[k] = String(v); }, getAttribute(k) { return a[k] == null ? null : a[k]; } }; }
async function render(change) {
  const els = {}, f = JSON.parse(JSON.stringify(FIX));
  if (change) change(f);
  const files = { '/data/where-to-hide.json': f.doc, '/data/where-to-hide/record.json': f.record, '/data/where-to-hide/all.json': f.all };
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id); return els[id] || null; }, addEventListener() {}, querySelector() { return null; } };
  const window = { addEventListener() {}, innerWidth: 1200, innerHeight: 900 };
  const ctx = { window, document, location: { hash: '' }, Math, JSON, Date, Object, console, isFinite, encodeURIComponent, setTimeout: (g) => setImmediate(g), clearTimeout() {}, fetch: (u) => { const d = files[u.split('?')[0]]; return Promise.resolve({ ok: !!d, status: d ? 200 : 404, json: () => Promise.resolve(d) }); } };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  const wait = async () => { for (let i = 0; i < 30; i++) await new Promise((r) => setImmediate(r)); };
  await wait();
  const press = (id, k) => els[id].onclick({ target: { closest: () => ({ getAttribute: () => k }) } });
  return { els, f, wait, press, ready: document.documentElement.getAttribute('data-wh-ready') };
}
const count = (s, re) => (s.match(re) || []).length;
const clean = (els) => { for (const id of Object.keys(els)) assert.doesNotMatch(els[id].innerHTML + els[id].textContent, /undefined|NaN|null%|\[object|Infinity/, id); };

test('the page holds every element the script fills, stays black and keeps its own order', () => {
  for (const m of JS.matchAll(/(?:\$|chips|keys|box|lines)\('([a-z0-9-]+)'/g)) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/); assert.match(PAGE, /html,body\{background:#000!important\}/);
  assert.match(PAGE, /data-jh-own-order/); assert.match(PAGE, /<body[^>]*data-jh-no-view/); assert.match(PAGE, /content="justhodl-where-to-hide"/);
  const css = PAGE.split('<style>')[1].split('</style>')[0]; assert.equal(css.split('{').length, css.split('}').length, 'every style block is closed');
  assert.doesNotMatch(PAGE + JS, /sharadar-bank|where-to-hide-bank/);
});

test('the S&P 500 is first in every list, and it draws every crisis by itself', async () => {
  const { els, f, ready } = await render(); assert.equal(ready, '1');
  for (const id of ['wh-assets', 'wh-funds', 'wh-stocks', 'wh-sectors', 'wh-young', 'wh-restless', 'wh-calmer', 'wh-p-stock', 'wh-p-fund', 'wh-broke'].filter((x) => els[x].innerHTML.includes('<tbody>'))) assert.match(els[id].innerHTML.split('<tbody>')[1].split('</tr>')[0], /S&amp;P 500/, id);
  const n = f.doc.assets.filter((x) => !x.gone).length;
  assert.equal(count(els['wh-assets'].innerHTML, /<td class="h"/g), n * f.doc.crises.length);
  assert.equal(count(els['wh-stocks'].innerHTML, /<tr( class="bench")? data-n/g), 16);
  assert.equal(count(els['wh-gb'].innerHTML, /class="wh-row"/g) > 20, true);
  assert.equal(count(els['wh-cost'].innerHTML, /<path /g), 3); assert.equal(count(els['wh-calm'].innerHTML, /<path /g), 3);
  clean(els);
});

test('nothing is called safe for certain, and a fall that is still open is told', async () => {
  const { els } = await render((f) => { const c = f.doc.crises[f.doc.crises.length - 1]; c.open = true; });
  assert.match(els['wh-read'].innerHTML, /Nothing here is safe for certain/); assert.match(els['wh-read'].innerHTML, /lost nothing in any of the|held or rose in/); assert.match(els['wh-read'].innerHTML, /A fall is open now/);
  assert.match(els['wh-assets'].innerHTML, /\*<\/th>/);
  const calm = await render((f) => { f.doc.crises.forEach((c) => { c.open = false; }); });
  assert.doesNotMatch(calm.els['wh-read'].innerHTML, /open now/);
});

test('every chip works and leaves no blank behind', async () => {
  const { els, press, f } = await render();
  press('wh-a-mode', 'dip'); assert.match(els['wh-a-mode'].innerHTML, /aria-pressed="true" data-k="dip"/);
  for (const k of f.doc.kinds) { press('wh-f-kind', k.k); assert.match(els['wh-funds'].innerHTML, new RegExp('>' + k.rows[0].t + '<')); }
  for (const g of Object.keys(f.record.test)) for (const r of f.record.rules) { press('wh-t-group', g); press('wh-t-rule', r[0]); assert.ok(count(els['wh-test'].innerHTML, /class="wh-row"/g) >= 8, g + r[0]); }
  press('wh-c-mode', 'year'); press('wh-v-mode', 'yoy'); press('wh-c-group', 'stockfund');
  for (const c of f.record.crises) press('wh-p-crisis', c.id);
  clean(els);
});

test('the test says how often hiding worked and names Covid', async () => {
  const { els, f } = await render();
  assert.match(els['wh-test-read'].innerHTML, /fell less than the middle stock in \d+ of \d+ crises/);
  assert.match(els['wh-c-read'].innerHTML, /Since 2011 the calm ones made/);
  assert.equal(count(els['wh-rules'].innerHTML, /✓<\/b>/g), Object.keys(f.record.chosen).length);
});

test('a name can be looked up, young ones say so, and a miss explains itself', async () => {
  const { els, wait, f } = await render(), c = f.all.cols;
  const q = els['wh-q'];
  q.value = f.all.rows[3][0].toLowerCase(); q.on_input(); await wait();
  assert.match(els['wh-found'].innerHTML, new RegExp('>' + f.all.rows[3][0] + '<')); assert.match(els['wh-found'].innerHTML.split('<tbody>')[1], /^<tr class="bench"/);
  const young = f.all.rows.find((x) => !x[c.indexOf('ranked')]); if (young) { q.value = young[0]; q.on_input(); await wait(); assert.match(els['wh-found'].innerHTML, /too young to rank/); }
  q.value = 'ZZZZZZ'; q.on_input(); await wait(); assert.match(els['wh-found'].innerHTML, /No match/);
  clean(els);
});

test('without the monthly record the page still opens, and without the day it says so', async () => {
  const a = await render((f) => { delete f.record; }); assert.equal(a.ready, '1'); assert.equal(a.els['s-test'].hidden, true); clean(a.els);
  const b = await render((f) => { delete f.doc; }); assert.equal(b.ready, 'error'); assert.match(b.els['wh-status'].textContent, /could not be read just now/);
});

test('an asset class without data is named, not hidden', async () => {
  const { els } = await render((f) => { f.doc.assets.push({ id: 'X', n: 'Municipal bonds', gone: true, missing: ['MUB'] }); });
  assert.match(els['wh-a-note'].innerHTML, /No data today for municipal bonds/);
});
