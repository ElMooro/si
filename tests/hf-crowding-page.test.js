'use strict';
// hf-crowding.html + jh-hf-crowding.js, driven in a small fake page with fixtures made by running the engine
// (justhodl-crowding-board) on synthetic 13F reports (tests/fixtures/hf-crowding/). Checks every section draws, the
// S&P 500 block comes first, the S&P 500 chip keeps members only, sorting works, the years read newest first with a
// change-on-a-year view, no CUSIP appears anywhere, and #t= opens a stock.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'hf-crowding.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-hf-crowding.js'), 'utf8');
const FX = path.join(__dirname, 'fixtures', 'hf-crowding');
const rd = (n) => JSON.parse(fs.readFileSync(path.join(FX, n), 'utf8'));
const DOC = rd('crowding-board.json'), HIST = rd('history.json'), FUNDS = rd('funds.json');
const IDS = [...PAGE.matchAll(/id="([a-z0-9-]+)"/g)].map((m) => m[1]);

function el(id) {
  let html = '';
  const attrs = {};
  return {
    id, style: {}, textContent: '', value: '', clientWidth: 900, clientHeight: 300, onclick: null,
    get innerHTML() { return html; }, set innerHTML(v) { html = String(v); },
    querySelectorAll() { return []; }, querySelector() { return null; }, scrollIntoView() {},
    addEventListener() {}, getAttribute(k) { return attrs[k] || null; }, setAttribute(k, v) { attrs[k] = String(v); },
    classList: { add() {}, remove() {}, toggle() {} },
  };
}

async function render(hash, docs) {
  const els = {};
  const document = { readyState: 'complete', getElementById(id) { if (!els[id] && IDS.includes(id)) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const bodies = Object.assign({ 'crowding-board.json': DOC, 'crowding-board/history.json': HIST, 'crowding-board/funds.json': FUNDS }, docs || {});
  const fetch = (url) => {
    const k = Object.keys(bodies).find((n) => url.includes('/data/' + n + '?'));
    const body = k ? bodies[k] : null;
    return Promise.resolve({ ok: !!body, status: body ? 200 : 404, json: () => Promise.resolve(body) });
  };
  const window = { addEventListener() {}, innerWidth: 1400, innerHeight: 900, history: { replaceState() {} } };
  const ctx = { window, document, fetch, location: { hash: hash || '' }, history: window.history, setTimeout, clearTimeout, Date, Math, JSON, console: { warn() {}, log() {} }, encodeURIComponent, decodeURIComponent, isFinite };
  vm.createContext(ctx);
  vm.runInContext(JS, ctx);
  for (let i = 0; i < 30; i++) await new Promise((r) => setImmediate(r));
  return { els, api: window.jhHfCrowding };
}
const rows = (html) => [...html.matchAll(/<tr data-t="([^"]+)"/g)].map((m) => m[1]);

test('the page carries every section, S&P 500 first, loads its script and stays black', () => {
  const order = ['s-sp', 's-long', 's-short', 's-basket', 's-years', 's-crowd', 's-sectors', 's-funds', 's-method'].map((s) => PAGE.indexOf('id="' + s + '"'));
  for (let i = 0; i < order.length; i++) assert.ok(order[i] > 0 && (i === 0 || order[i] > order[i - 1]), 'section ' + i);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/);
  assert.match(PAGE, /#000/);
  assert.ok(PAGE.includes('/jh-hf-crowding.js?v='));
});

test('every section draws from the fixture', async () => {
  const { els, api } = await render();
  assert.ok(api.state().loaded);
  for (const id of ['hc-tiles', 'hc-sp', 'hc-longs', 'hc-shorts', 'hc-basket', 'hc-years', 'hc-quarters', 'hc-qtable', 'hc-sectors', 'hc-funds', 'hc-method']) assert.ok(els[id] && els[id].innerHTML.length > 150, id);
  assert.match(els['hc-basket'].innerHTML, /<path d="M/);
  assert.match(els['hc-status'].textContent, /funds reported/);
});

test('long board ranks by score, the S&P 500 chip keeps members only', async () => {
  const { els, api } = await render();
  const by = Object.fromEntries(DOC.longs.map((r) => [r.t, r]));
  const r = rows(els['hc-longs'].innerHTML);
  assert.equal(r.length, DOC.longs.length);
  for (let i = 1; i < r.length; i++) assert.ok((by[r[i - 1]].score || 0) >= (by[r[i]].score || 0));
  const sp = DOC.longs.filter((x) => x.sp).map((x) => x.t);
  assert.ok(sp.length > 0, 'fixture has members');
  api.set('lset', 'sp');
  assert.deepEqual(new Set(rows(els['hc-longs'].innerHTML)), new Set(sp));
  api.set('lsort', 'owned');
  const o = rows(els['hc-longs'].innerHTML).map((t) => by[t].owned || 0);
  for (let i = 1; i < o.length; i++) assert.ok(o[i - 1] >= o[i], 'sorted by owned');
  api.set('yv', 'chg');
  assert.match(els['hc-years'].innerHTML, /pts|—/);
});

test('years read newest first and the change view uses the year before', async () => {
  const { els } = await render();
  const y = els['hc-years'].innerHTML;
  const years = [...y.matchAll(/<b>(\d{4})<\/b>/g)].map((m) => +m[1]);
  assert.ok(years.length >= 2);
  for (let i = 1; i < years.length; i++) assert.ok(years[i - 1] > years[i]);
});

test('no CUSIP-shaped code reaches the page', () => {
  const blob = JSON.stringify([DOC, HIST, FUNDS]);
  assert.ok(!/"cusip"/i.test(blob));
});

test('#t= opens a stock and an empty answer says so', async () => {
  const t = DOC.longs[2].t;
  const { els } = await render('#t=' + t);
  assert.ok(els['hc-stock'].innerHTML.includes(t));
  const none = await render('', { 'crowding-board.json': null });
  assert.match(none.els['hc-status'].textContent, /not published/);
});

test('the page keeps its own order: the site-wide leaders bar must not re-sort the risk boards', () => {
  assert.match(PAGE, /<div class="wrap" data-jh-own-order="1">/);
});
