'use strict';
// leading-indicators.html + jh-leading-indicators.js in a small fake page, on documents scripts/leading_indicators/fake.py made from random numbers.
// Khalid, 2026-12-31: "Do the same for Leading indicators. There is also a tradinview list for that one too".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'leading-indicators.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-leading-indicators.js'), 'utf8');
const FIX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/leading-indicators/page.json.gz'))));
let WIDE = 700;

function el(id) { let html = ''; const a = {}; return { id, value: '', hidden: false, style: {}, options: [], clientWidth: WIDE, clientHeight: 300, seen: 0, textContent: '', scrollIntoView() { this.seen++; }, querySelectorAll() { return []; }, querySelector() { return null; }, addEventListener() {}, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); if (id === 'li-pick') this.options = html.match(/<option/g) || []; }, setAttribute(k, v) { a[k] = String(v); }, getAttribute(k) { return a[k] == null ? null : a[k]; }, viewBox: { baseVal: { width: 0 } }, remove() {}, removeAttribute(k) { delete a[k]; }, appendChild() {}, getBoundingClientRect() { return { left: 0, top: 0, right: 700, bottom: 300, width: 700, height: 300 }; } }; }
async function render(change, hash, wide) {
  WIDE = wide || 700;
  const f = JSON.parse(JSON.stringify(FIX)), els = {}; if (change) change(f);
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const location = { hash: hash || '' }, window = { addEventListener() {}, innerWidth: 1440, innerHeight: 900, location };
  const ctx = { window, document, location, history: { replaceState() {} }, Math, JSON, Date, Object, String, Promise, console, isFinite, encodeURIComponent, decodeURIComponent, setTimeout, clearTimeout, fetch: (u) => { const d = f[u.split('?')[0].slice(1)]; return Promise.resolve({ ok: !!d, status: d ? 200 : 404, json: () => Promise.resolve(d) }); } };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  const wait = async () => { for (let i = 0; i < 40; i++) await new Promise((r) => setImmediate(r)); };
  await wait();
  const press = async (id, k) => { els[id].onclick({ target: { closest: (s) => (s === '[data-k]' ? { getAttribute: () => String(k) } : null) } }); await wait(); };
  return { els, f, press, wait, J: window, ready: document.documentElement.getAttribute('data-li-ready') };
}
const count = (s, re) => (s.match(re) || []).length;
const clean = (els) => { for (const id of Object.keys(els)) assert.doesNotMatch(els[id].innerHTML + els[id].textContent, /undefined|NaN|null|\[object|Infinity/, id); };
const D = FIX['data/leading-indicators.json'];
const errs = (w) => assert.deepEqual([...(w.__liErr || [])], []);

test('the page holds every element the script fills, stays black, keeps its own order and names no private store', () => {
  for (const m of JS.matchAll(/(?:\$|chips|box)\('([a-z0-9-]+)'/g)) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /html,body\{background:#000!important\}/); assert.match(PAGE, /data-jh-own-order/);
  assert.doesNotMatch(PAGE + JS, /leading-indicators-bank/); assert.doesNotMatch(PAGE, /var\(--ne\)/);
});

test('all 62 tickers are listed, the S&P 500 first and the largest economies after it', async () => {
  const { els, ready, J } = await render(); assert.equal(ready, '0'); errs(J);
  const rows = els['li-list'].innerHTML.split('<tbody>')[1].split('<tr').slice(1);
  assert.equal(rows.length, 63); assert.match(rows[0], /S&amp;P 500/);
  const c = rows.slice(1).map((r) => />([^<:]+): /.exec(r)[1]); assert.ok(c.indexOf('United States') < c.indexOf('China') && c.indexOf('China') < c.indexOf('Germany') && c.indexOf('Germany') < c.indexOf('Malaysia'));
  for (const r of D.rows) assert.ok(els['li-list'].innerHTML.includes(r.t.split('+')[0].split(':').pop()), r.t);
  clean(els);
});

test('every ticker that is not live is named with its reason', async () => {
  const { els } = await render(), no = D.rows.filter((r) => !r.live);
  assert.ok(no.length >= 5); for (const r of no) assert.ok(els['li-not'].innerHTML.includes(r.t.split(':')[1]), r.t);
  assert.match(els['li-not-sub'].textContent, new RegExp('^' + no.length + ' not live'));
});

test('every indicator, view and filter opens without a gap in the words, wide and narrow', async () => {
  for (const w of [1300, 360]) {
    const { els, press, wait, J } = await render(null, '', w);
    for (const k of Object.keys(D.series)) { els['li-pick'].value = k; els['li-pick'].onchange(); await wait(); assert.match(els['li-what'].innerHTML, /Before falls/); clean(els); }
    for (const [id, ks] of [['li-brk', ['breadth_year', 'breadth_first', 'breadth']], ['li-brr', ['1966', '2019']], ['li-mapk', ['y', 'v']], ['li-kind', ['lead', 'survey', 'act', 'hard', 'up', 'dn', 'all']], ['li-oner', ['1955', '2019']], ['li-leadk', ['starts', 'tops']]]) for (const k of ks) { await press(id, k); clean(els); }
    errs(J);
  }
});

test('the head and the first cells say what the figures say', async () => {
  const { els } = await render(), b = D.breadth;
  assert.match(els['li-now'].innerHTML, new RegExp(b.up + ' of ' + b.of)); assert.equal(count(els['li-cells'].innerHTML, /<g data-k/g), 17); assert.equal(count(els['li-pts'].innerHTML, /li-pt"/g), D.say.points.length);
  assert.equal(count(els['li-parts'].innerHTML, /<g data-tip/g), D.us.parts.length); assert.ok(els['li-tiles'].innerHTML.indexOf('S&amp;P 500') < els['li-tiles'].innerHTML.indexOf('Countries'));
});

test('a missing document says so and never shows a made-up figure', async () => {
  const b = await render((f) => { delete f['data/leading-indicators.json']; }); assert.equal(b.ready, 'none'); assert.match(b.els['li-status'].textContent, /could not be read/);
});
