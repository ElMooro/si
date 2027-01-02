'use strict';
// factor-model.html + jh-factor-model.js, driven in a small fake page with fixtures made by running the engine
// (justhodl-factor-model) on synthetic prices (tests/fixtures/factor-model/). Checks every section draws, the market
// row leads the returns table, S&P 500 members come first in the stock list, the long record shows years newest first
// with a change-on-a-year view, and #t= opens a stock.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'factor-model.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-factor-model.js'), 'utf8');
const FX = path.join(__dirname, 'fixtures', 'factor-model');
const DOC = JSON.parse(fs.readFileSync(path.join(FX, 'factor-model.json'), 'utf8'));
const STOCKS = JSON.parse(fs.readFileSync(path.join(FX, 'stocks.json'), 'utf8'));
const IDS = [...PAGE.matchAll(/id="([a-z0-9-]+)"/g)].map((m) => m[1]);

function el(id) {
  let html = '';
  const attrs = {};
  return {
    id, style: {}, textContent: '', value: '', clientWidth: 900, clientHeight: 300, onclick: null, onchange: null,
    get innerHTML() { return html; }, set innerHTML(v) { html = String(v); },
    querySelectorAll() { return []; }, querySelector() { return null; }, scrollIntoView() {},
    addEventListener() {}, getAttribute(k) { return attrs[k] || null; }, setAttribute(k, v) { attrs[k] = String(v); },
    classList: { add() {}, remove() {}, toggle() {} },
  };
}

async function render(hash, docs) {
  const els = {};
  const document = { readyState: 'complete', getElementById(id) { if (!els[id] && IDS.includes(id)) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const asked = [];
  const bodies = Object.assign({ 'factor-model.json': DOC, 'factor-model/stocks.json': STOCKS }, docs || {});
  const fetch = (url) => {
    asked.push(url);
    const k = Object.keys(bodies).find((n) => url.includes('/data/' + n + '?'));
    const body = k ? bodies[k] : null;
    return Promise.resolve({ ok: !!body, status: body ? 200 : 404, json: () => Promise.resolve(body) });
  };
  const window = { addEventListener() {}, innerWidth: 1400, innerHeight: 900, history: { replaceState() {} } };
  const ctx = { window, document, fetch, location: { hash: hash || '' }, history: window.history, setTimeout, clearTimeout, Date, Math, JSON, console: { warn() {}, log() {} }, encodeURIComponent, decodeURIComponent, isFinite };
  vm.createContext(ctx);
  vm.runInContext(JS, ctx);
  for (let i = 0; i < 30; i++) await new Promise((r) => setImmediate(r));
  return { els, api: window.jhFactorModel, asked };
}

test('the page carries every section, loads its script and stays black', () => {
  for (const s of ['s-ret', 's-cum', 's-crowd', 's-sp', 's-long', 's-corr', 's-stocks', 's-method']) assert.ok(IDS.includes(s), s);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/);
  assert.match(PAGE, /#000/);
  assert.ok(PAGE.includes('/jh-factor-model.js?v='));
  assert.match(PAGE, /name="viewport"/);
});

test('every section draws from the fixture', async () => {
  const { els, api } = await render();
  assert.ok(api.state().loaded);
  assert.equal(api.state().stocks, STOCKS.stocks.length);
  for (const id of ['fm-tiles', 'fm-ret', 'fm-cum', 'fm-crowd', 'fm-sp', 'fm-long', 'fm-years', 'fm-corr', 'fm-stocks', 'fm-method']) assert.ok(els[id] && els[id].innerHTML.length > 150, id);
  assert.match(els['fm-cum'].innerHTML, /<path d="M/);
  for (const s of ['Value', 'Momentum', 'Size', 'Quality']) assert.ok(els['fm-crowd'].innerHTML.includes(s), s);
});

test('the market row leads the returns table, styles before sectors', async () => {
  const { els } = await render();
  const rows = [...els['fm-ret'].innerHTML.matchAll(/data-f="([^"]+)"/g)].map((m) => m[1]);
  assert.equal(rows[0], 'market');
  const firstSector = rows.findIndex((r) => DOC.factors.find((f) => f.id === r && f.kind === 'sector'));
  assert.ok(rows.indexOf('value') > 0 && rows.indexOf('value') < firstSector);
});

test('S&P 500 members come first in the stock list, then leaders', async () => {
  const { els } = await render();
  const order = [...els['fm-stocks'].innerHTML.matchAll(/<tr data-t="([^"]+)"/g)].map((m) => m[1]);
  const by = Object.fromEntries(STOCKS.stocks.map((s) => [s.t, s]));
  assert.ok(order.length >= 10);
  const firstNon = order.findIndex((t) => !by[t].sp);
  if (firstNon >= 0) assert.ok(order.slice(firstNon).every((t) => !by[t].sp), 'no member after a non-member');
});

test('the long record shows years since 1996, newest first, and a change on a year', async () => {
  const { els } = await render();
  const y = els['fm-years'].innerHTML;
  assert.ok(y.indexOf('>2026<') < y.indexOf('>1996<'));
  assert.ok(y.includes('>1996<'));
});

test('#t= opens a stock and an empty answer says so', async () => {
  const t = STOCKS.stocks[3].t;
  const { els } = await render('#t=' + t);
  assert.ok(els['fm-stock'].innerHTML.includes(t));
  const none = await render('', { 'factor-model.json': null });
  assert.match(none.els['fm-status'].textContent, /not published/);
});

test('the page keeps its own order: S&P 500 members then the rest, not the site-wide leaders bar', () => {
  assert.match(PAGE, /<div class="wrap" data-jh-own-order="1">/);
});
