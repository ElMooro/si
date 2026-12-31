'use strict';
// new-orders.html + jh-new-orders.js in a small fake page, on what scripts/new_orders/run.py worked out from the public figures of Dec 31 2026.
// Khalid, 2026-12-31: "The next engine and page i want you to build is New orders. My tradingview has a list of New orders tickers that you can add to my
// engine and page . Make sure the page has an icon in go".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'new-orders.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-new-orders.js'), 'utf8');
const FIX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/new-orders/page.json.gz'))));

function el(id) { let html = ''; const a = {}; return { id, children: [], addEventListener() {}, value: '', hidden: false, style: {}, options: [], clientWidth: 700, clientHeight: 300, seen: 0, textContent: '', scrollIntoView() { this.seen++; }, querySelectorAll() { return []; }, querySelector() { return null; }, addEventListener() {}, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); if (id === 'bs-pick') this.options = html.match(/<option/g) || []; }, setAttribute(k, v) { a[k] = String(v); }, getAttribute(k) { return a[k] == null ? null : a[k]; }, getBoundingClientRect() { return { left: 0, top: 0, right: 700, bottom: 300, width: 700, height: 300 }; } }; }
async function render(change, hash) {
  const f = JSON.parse(JSON.stringify(FIX)), els = {}; if (change) change(f);
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id); return els[id] || null; }, addEventListener() {}, querySelectorAll() { return []; } };
  const location = { hash: hash || '' }, window = { addEventListener() {}, innerWidth: 1440, innerHeight: 900, location };
  const ctx = { window, document, location, history: { replaceState() {} }, Math, JSON, Date, Object, String, Promise, console, isFinite, encodeURIComponent, decodeURIComponent, setTimeout, clearTimeout, fetch: (u) => { const d = f[u.split('?')[0].slice(1)]; return Promise.resolve({ ok: !!d, status: d ? 200 : 404, json: () => Promise.resolve(d) }); } };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  const wait = async () => { for (let i = 0; i < 40; i++) await new Promise((r) => setImmediate(r)); };
  await wait();
  const press = async (id, k) => { els[id].onclick({ target: { closest: (s) => (s === '[data-k]' ? { getAttribute: () => String(k) } : null) } }); await wait(); };
  return { els, f, press, wait, J: window.JHNewOrders, ready: document.documentElement.getAttribute('data-no-ready') };
}
const count = (s, re) => (s.match(re) || []).length;
const clean = (els) => { for (const id of Object.keys(els)) assert.doesNotMatch(els[id].innerHTML + els[id].textContent, /undefined|NaN|null|\[object|Infinity/, id); };
const D = FIX['data/new-orders.json'];

test('the page holds every element the script fills and names no private store', () => {
  for (const m of JS.matchAll(/(?:\$|chips|keys|lines)\('([a-z0-9-]+)'/g)) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /html,body\{background:#000!important\}/); assert.match(PAGE, /data-jh-own-order/); assert.match(PAGE, /jh-reskin-skip/); assert.match(JS, /jh-reskin-skip/);
  assert.doesNotMatch(PAGE + JS, /new-orders-bank|boom-signs-bank|justhodl-ai-8/);
});

test('it draws whole, with the S&P 500 first in every list', async () => {
  const { els, ready } = await render(); assert.equal(ready, '1');
  for (const id of ['no-ind', 'no-land', 'no-his', 'no-co', 'no-test']) assert.match(els[id].innerHTML.split('<tbody>')[1].split('</th>')[0], /S&amp;P 500/, id);
  assert.equal(count(els['no-tiles'].innerHTML, /<button/g), 6); assert.equal(count(els['no-say'].innerHTML, /<dt>/g), D.read.say.length);
  assert.equal(count(els['no-svg'].innerHTML, /<path /g), 2); assert.equal(count(els['no-i-svg'].innerHTML, /<path /g), 2); assert.equal(count(els['no-b-svg'].innerHTML, /<path /g), 2);
  clean(els);
});

test('every ticker of his lists is on the page, live or with the reason', async () => {
  const { els, press } = await render(), all = els['no-his'].innerHTML;
  const names = D.tickers.flatMap((x) => [x.t, ...x.also]); assert.equal(names.length, D.live[1]); assert.equal(new Set(names).size, names.length); assert.ok(D.live[0] >= 55);
  for (const t of names) assert.ok(all.includes(t.replace(/ECONOMICS:|FRED:/g, '')), t);
  for (const x of D.tickers) if (x.how !== 'same') assert.ok(x.note.length > 20, x.t);
  for (const l of D.lists) { await press('no-lists', l.name); assert.equal(count(els['no-his'].innerHTML.split('<tbody>')[1], /<tr/g) - 1, D.tickers.filter((x) => x.lists.includes(l.name)).length, l.name); clean(els); }
});

test('every figure opens in every view, against everything, from every start', async () => {
  const { els, press, J } = await render();
  for (const id of Object.keys(FIX['data/new-orders/history.json'].s).filter((x) => !/^b:/.test(x))) { J.pick(id); assert.match(els['no-name'].innerHTML, /<b>[^<]+<\/b>/, id); assert.ok(count(els['no-svg'].innerHTML, /<path d="M/g) >= 1, id); clean(els); }
  J.pick('us:DGORDER');
  for (const v of ['level', 'year']) for (const c of ['sp', 'output', 'jobs', 'none']) for (const s of ['1950-01', '1996-01', '2011-01', '2020-01']) { await press('no-view', v); await press('no-vs', c); await press('no-span', s); assert.equal(count(els['no-svg'].innerHTML, /<path d="M/g), c === 'none' ? 1 : 2); clean(els); }
});

test('the yearly change on the chart is the one the engine worked out', async () => {
  const { J } = await render(), h = FIX['data/new-orders/history.json'].s['us:DGORDER'][1], n = h.length, m3 = (k) => (h[k] + h[k - 1] + h[k - 2]) / 3;
  assert.ok(Math.abs(100 * (m3(n - 1) / m3(n - 13) - 1) - D.gauges.find((g) => g.id === 'us:DGORDER').r) < .06); assert.equal(J.state.id, 'us:DGORDER');
});

test('every industry opens, every order of the table sorts by what it says, and the parts add up', async () => {
  const { els, press, J } = await render();
  for (const k of ['real', 'uo', 'btb', 's6', 'yoy']) { await press('no-ind-sort', k); const a = els['no-ind'].innerHTML.split('data-s="').slice(3).map((r) => D.industries.find((x) => x.k === r.split('"')[0])[k]).filter((v) => typeof v === 'number'); assert.ok(a.length > 15 && a.every((v, i) => !i || v <= a[i - 1]), k); clean(els); }
  for (const x of D.industries) { J.state.one = x.k; await press('no-i-view', 'level'); assert.equal(count(els['no-i-svg'].innerHTML, /<path d="M/g), 3, x.n); await press('no-i-view', 'year'); clean(els); }
  assert.ok(Math.abs(D.parts.rows.reduce((s, x) => s + x[1], 0) - D.parts.total) < .15);
});

test('the tests are told from their own numbers, and a missing part leaves no gap', async () => {
  const a = await render(); for (const k of ['turn3', 'turn12', 'level']) { await a.press('no-form', k); clean(a.els); }
  assert.match(a.els['no-verdict'].innerHTML, new RegExp(D.test.luck[0] + ' of ' + D.test.luck[3] + ' tries'));
  const b = await render((f) => { delete f['data/new-orders.json'].test.industries; f['data/new-orders.json'].companies = []; f['data/new-orders/industries.json'] = null; f['data/new-orders.json'].sources.cbi.ok = false; });
  assert.equal(b.ready, '1'); assert.match(b.els['no-verdict'].innerHTML, /Not tested today/); assert.equal(b.els['s-co'].hidden, true); assert.match(b.els['no-status'].textContent, /Kept from an earlier day: Confederation/);
});
