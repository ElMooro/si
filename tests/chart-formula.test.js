'use strict';
// Spread and formula charts (2026-12-14): Khalid's standing ask (Dec 13) to add pro features from Bloomberg and similar platforms.
// XLK/SPY, US10Y - US02Y or any symbol math charts as real candles from bars already in the system. The byte ledger takes this
// layer off first (tests/fixtures/chart-formula/pairs.json).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const vm = require('node:vm');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const ENGINE = read('jh-chart-engine.js'), HTML = read('chart.html');
const LAYER = require('./fixtures/chart-formula/pairs.json');
const block = ENGINE.slice(ENGINE.indexOf('  var FM_FX='), ENGINE.indexOf('  async function formulaBars('));
function scope() { const c = { Map, Math, Number, String, Date, isFinite }; vm.createContext(c); vm.runInContext(block, c); return c; }

test('formulas are told apart from tickers, futures, currency pairs and provider ids', () => {
  const c = scope();
  for (const s of ['XLK/SPY', 'US10Y - US02Y', '=US10Y-US02Y', '(XLY+XLK)/2', 'SPY*10', 'GLD/SLV', 'FRED:DGS10 - FRED:DGS2']) assert.equal(c.fmIs(s), true, s);
  for (const s of ['AAPL', 'GC=F', 'BRK-B', 'US10Y-US02Y', 'EUR/USD', 'FRED:DGS10/X', 'X:BTCUSD', '^GSPC', '', null, 'SPY/', '/SPY', 'A/B/C/D/E/F/G/H/I/J'])
    assert.equal(c.fmIs(s), false, String(s));
});
test('a formula is written one way, so the same chart has one name', () => {
  const c = scope();
  assert.equal(c.fmNorm('xlk / spy'), 'XLK/SPY');
  assert.equal(c.fmNorm('us10y-us02y'.replace('-', ' - ')), 'US10Y - US02Y');
  assert.equal(c.fmNorm('=us10y-us02y'), 'US10Y - US02Y');
  assert.equal(c.fmNorm('(xly + xlk) / 2'), '(XLY + XLK)/2');
  assert.equal(c.fmNorm('FRED:DGS10 - FRED:DGS2'), 'FRED:DGS10 - FRED:DGS2');
  for (const [s] of c.FM_PRESETS) { assert.equal(c.fmIs(s), true, s); assert.equal(c.fmNorm(s), s, s); }
});
test('legs line up on the day, each price field comes from the same field of each leg, and no volume is made up', () => {
  const c = scope(), f = c.fmParse('XLK/SPY'), D = 86400, T = Date.UTC(2026, 10, 2) / 1000;
  const a = [0, 1, 2, 3].map(i => ({ time: T + i * D, open: 200, high: 220, low: 190, close: 210, volume: 5 }));
  const b = [1, 2, 3, 4].map(i => ({ time: T + i * D + 3600, open: 100, high: 110, low: 95, close: 105, volume: 9 }));
  const out = c.fmCombine(f, [a, b], false);
  assert.equal(out.length, 3);                                     // only days both legs have
  assert.equal(out[0].time, T + D);
  assert.equal(out[0].open, 2); assert.equal(out[0].close, 2);
  assert.equal(out[0].high, 2); assert.equal(out[0].low, 2);       // 220/110 and 190/95 are both 2
  for (const r of out) assert.equal(r.volume, null);
  const s = c.fmCombine(c.fmParse('US10Y - US02Y'), [[{ time: T, open: 4.2, high: 4.3, low: 4.1, close: 4.25 }], [{ time: T, open: 3.9, high: 4.0, low: 3.8, close: 3.95 }]], false);
  assert.ok(Math.abs(s[0].close - 0.3) < 1e-9);
  assert.ok(s[0].high >= Math.max(s[0].open, s[0].close) && s[0].low <= Math.min(s[0].open, s[0].close));
});
test('search offers the formula, a spread for a dashed pair, and the ready-made spreads', () => {
  const r = ENGINE.slice(ENGINE.indexOf('function renderSymSearch'));
  assert.ok(r.includes('"Chart this formula"') && r.includes('"Chart as a spread"') && r.includes('FM_PRESETS.forEach'));
  assert.ok(ENGINE.includes('window.addEventListener("jh-chart-open"'));
});
test('chart.html asks for the new engine, and the ledger takes this layer off first', () => {
  assert.ok(HTML.includes('&dk=20261213b&fm=20261214&'));
  const dark = require('./fixtures/chart-dark-theme/pairs.json');
  for (const [f, raw] of [['jh-chart-engine.js', ENGINE], ['chart.html', HTML]]) {
    assert.equal(sha(ledger.peelPanels(raw, f)), LAYER[f].after, f);   // the panels layer (2026-12-14) sits on top
    const before = ledger.peelFormula(raw, f);
    assert.equal(sha(before), LAYER[f].before, f);
    assert.equal(LAYER[f].before, dark[f].after, f + ' sits on the dark theme layer');
    assert.ok(!before.includes('function fmIs(') && !before.includes('&fm='), f);
  }
});

test('symbol search dialog puts a "Chart this formula" row first for math and sends it to the engine', () => {
  const fs = require('node:fs'), path = require('node:path');
  const s = fs.readFileSync(path.join(__dirname, '..', 'jh-uni-search.js'), 'utf8');
  const m = s.match(/function fmLike[\s\S]*?\n  }\n/);
  assert.ok(m, 'fmLike present');
  const fmLike = new Function(m[0] + ';return fmLike')();
  for (const q of ['XLK/SPY', 'US10Y - US02Y', '(GLD+SLV)/2', '=SPY*2']) assert.equal(fmLike(q), true, q);
  for (const q of ['AAPL', 'BTC-USD', 'EUR/USD', 'AMEX:XLY/AMEX:XLP', '']) assert.equal(fmLike(q), false, q);
  assert.ok(s.includes('name: "Chart this formula"'));
  assert.ok(s.includes('if (r.kind === "formula" && how !== "add"'));
  assert.ok(s.includes('root.jhGoSymbol(r.id, how === "compare"'));
});
