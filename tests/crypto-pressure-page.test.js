'use strict';
// crypto-pressure.html + jh-crypto-pressure.js, driven in a small fake page with a fixture made by running the engine with
// fake Binance answers (tests/fixtures/crypto-pressure/make_fixture.py). Checks every section draws, Bitcoin is the first
// row of every list, leaders come next, stablecoins stay out, and #c= opens a coin.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'crypto-pressure.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-crypto-pressure.js'), 'utf8');
const FX = path.join(__dirname, 'fixtures', 'crypto-pressure');
const gz = (n) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(FX, n))).toString('utf8'));
const DOC = gz('doc.json.gz'), HIST = gz('history.json.gz'), COINS = { SOL: gz('coin-SOL.json.gz'), BTC: gz('coin-BTC.json.gz') };
const IDS = ['cp-status', 'cp-read', 'cp-tiles', 'cp-imb-g', 'cp-imb-v', 'cp-imb', 'cp-imb-note', 'cp-metric', 'cp-grid', 'cp-grid-note',
  'cp-mapwin', 'cp-mapsize', 'cp-map', 'cp-bwin', 'cp-boards', 'cp-months', 'cp-ymode', 'cp-years', 'cp-coin-sel', 'cp-crange',
  'cp-coin', 'cp-coin-note', 'cp-coin-years', 'cp-method', 'cp-tip', 's-coin'];

function el(id) {
  let html = '';
  const attrs = {};
  return {
    id, style: {}, textContent: '', value: '', clientWidth: 900, clientHeight: id === 'cp-map' ? 460 : 300, onclick: null, onchange: null,
    get innerHTML() { return html; }, set innerHTML(v) { html = String(v); },
    querySelectorAll() { return []; }, querySelector() { return null; },
    addEventListener() {}, getAttribute(k) { return attrs[k] || null; }, setAttribute(k, v) { attrs[k] = String(v); }, attrs,
    classList: { add() {}, remove() {}, toggle() {} },
  };
}

async function render(hash) {
  const els = {};
  const document = {
    readyState: 'complete',
    getElementById(id) { if (!els[id] && IDS.includes(id)) els[id] = el(id); return els[id] || null; },
    addEventListener() {},
  };
  const asked = [];
  const fetch = (url) => {
    asked.push(url);
    const m = /\/c\/([A-Z]+)\.json/.exec(url);
    const body = m ? COINS[m[1]] : /history/.test(url) ? HIST : DOC;
    return Promise.resolve({ ok: !!body, status: body ? 200 : 404, json: () => Promise.resolve(body) });
  };
  const window = { addEventListener() {}, innerWidth: 1400, innerHeight: 900, history: { replaceState() {} } };
  const ctx = { window, document, fetch, location: { hash: hash || '' }, setTimeout, clearTimeout, Date, Math, JSON, console, encodeURIComponent, decodeURIComponent, isFinite };
  vm.createContext(ctx);
  vm.runInContext(JS, ctx);
  for (let i = 0; i < 30; i++) await new Promise((r) => setImmediate(r));
  return { els, api: window.JHCryptoPressure, asked };
}
const rowsOf = (html) => [...html.matchAll(/<tr[^>]*data-s="([^"]+)"/g)].map((m) => m[1]);

test('the page carries every section, loads its script and stays black', () => {
  for (const id of IDS) assert.ok(PAGE.includes('id="' + id + '"'), id);
  for (const s of ['s-imb', 's-grid', 's-map', 's-boards', 's-months', 's-years', 's-coin', 's-method']) assert.ok(PAGE.includes('id="' + s + '"'), s);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/);
  assert.match(PAGE, /--bg:#000/);
  assert.ok(PAGE.includes('/jh-crypto-pressure.js?v='));
  assert.match(PAGE, /name="viewport"/);
});

test('every section draws from the fixture', async () => {
  const { els, api } = await render();
  assert.equal(api.version, '1.0.0');
  assert.match(els['cp-status'].textContent, /\d+ coins/);
  assert.match(els['cp-read'].textContent, /Altcoins .* over a year/);
  for (const id of ['cp-tiles', 'cp-imb', 'cp-grid', 'cp-map', 'cp-boards', 'cp-months', 'cp-years', 'cp-coin', 'cp-coin-years', 'cp-method']) assert.ok(els[id].innerHTML.length > 200, id);
  assert.match(els['cp-imb'].innerHTML, /<path d="M/);
  assert.match(els['cp-imb-note'].innerHTML, /Altcoins/);
  assert.match(els['cp-coin'].innerHTML, /cumulative volume delta/);
});

test('Bitcoin is the first row of every list and leaders by dollars traded follow', async () => {
  const { els } = await render();
  for (const id of ['cp-grid', 'cp-months', 'cp-years']) {
    const r = rowsOf(els[id].innerHTML);
    assert.equal(r[0], 'BTC', id);
    assert.equal(r.filter((s) => s === 'BTC').length, 1, id + ' lists Bitcoin once');
  }
  const by = Object.fromEntries(DOC.coins.map((c) => [c.s, c]));
  const order = rowsOf(els['cp-grid'].innerHTML).slice(1).map((s) => by[s]['30d'].vol);
  for (let i = 1; i < order.length; i++) assert.ok(order[i - 1] >= order[i], 'most traded first');
  const boards = els['cp-boards'].innerHTML;
  for (const b of ['bought', 'sold', 'flow_in', 'flow_out', 'buy_share', 'sell_share']) assert.ok(boards.includes('data-b="' + b + '"'), b);
  assert.ok(boards.indexOf('cp-row bench') < boards.indexOf('<em>1</em>'));
  assert.equal((boards.match(/cp-row bench/g) || []).length, 6, 'Bitcoin pinned on all six boards');
  assert.ok(!/data-s="USDC"/.test(els['cp-grid'].innerHTML), 'stablecoins left out');
  assert.ok(els['cp-coin-sel'].innerHTML.indexOf('BTC') < els['cp-coin-sel'].innerHTML.indexOf('SOL'));
});

test('the years table goes back to the first listing year with the three totals first', async () => {
  const { els } = await render();
  const r = rowsOf(els['cp-years'].innerHTML);
  assert.deepEqual(r.slice(0, 3), ['BTC', 'ETH', 'ALTS']);
  assert.match(els['cp-years'].innerHTML, />2018</);
  assert.match(els['cp-years'].innerHTML, />2026</);
});

test('heat map tiles stay inside the box', async () => {
  const { els } = await render();
  const tiles = [...els['cp-map'].innerHTML.matchAll(/left:([\d.]+)px;top:([\d.]+)px;width:([\d.]+)px;height:([\d.]+)px/g)];
  assert.ok(tiles.length >= 10);
  for (const m of tiles) assert.ok(+m[1] + +m[3] <= 900.5 && +m[2] + +m[4] <= 460.5);
});

test('#c= opens that coin and loads its tape', async () => {
  const { api, asked, els } = await render('#c=SOL');
  assert.equal(api.state.coin, 'SOL');
  assert.ok(asked.some((u) => /\/c\/SOL\.json/.test(u)));
  assert.match(els['cp-coin-note'].innerHTML, /Solana \(SOL\)/);
  const b = await render();
  assert.equal(b.api.state.coin, 'BTC');
});
