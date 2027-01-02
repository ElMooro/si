'use strict';
// Fund style analysis page (jh-fund-style.js on fund-style.html), from justhodl-fund-style (weights and fit statistics only).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const W = require(path.join(R, 'jh-fund-style.js'));
const PAGE = fs.readFileSync(path.join(R, 'fund-style.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const F = ['IVE', 'IVW', 'IJS', 'IJT', 'EFA', 'EEM', 'SHY', 'TLT', 'LQD', 'HYG', 'GLD', 'VNQ', 'DBC'];
const w = (a) => F.map((_, i) => a[i] || 0);
const DOC = {
  month: '2026-11', factors: F.map((t, i) => ({ t, n: ['US large value', 'US large growth', 'US small value', 'US small growth', 'Developed markets abroad', 'Emerging markets', 'Short Treasuries (cash-like)', 'Long Treasuries', 'Company bonds', 'High yield bonds', 'Gold', 'US property (REITs)', 'Commodities'][i] })),
  rows: { SPY: w([0.45, 0.55]).concat([0.99, 0.6, 'f']), TLT: w({ 7: 1 }).concat([0.99, 0.3, 'f']), SHY: w({ 6: 1 }).concat([1, 0.1, 'f']), AAPL: w({ 1: 0.9, 7: 0.1 }).concat([0.5, 18, 's']) },
  active: ['TLT', 'SPY', 'SHY'], counts: { funds: 3, stocks: 1 },
  perf_cols: ['beta', 'up', 'down', 'alpha', 'ir', 'sortino', 'maxdd', 'under'], perf: { SPY: [1, 100, 100, 0, null, 1.1, -50.8, 73], TLT: [0.1, 5, -20, 2.1, -0.4, 0.2, -48, 60] },
  perf_test: { capture: { early: { years: 10, hi: 1.2, rest: -0.5 }, late: { years: 15, hi: -2.1, rest: -1 }, verdict: 'no edge' }, ir: { early: { years: 10, hi: 0.5, rest: 0 }, late: { years: 15, hi: 0.3, rest: -0.2 }, verdict: 'held up in both periods' } },
  drift: { SPY: Array.from({ length: 11 }, (_, i) => [String(2016 + i) + '-11'].concat(w([0.5, 0.5]), [0.99])) },
  test: { funds: 150, fit_in: 0.93, next_year: 0.88, held_80: 71, fitted_to: '2025-11', checked_to: '2026-11' },
};

test('tiles, look-up and the fund list with the S&P 500 fund first', () => {
  assert.match(W.tiles(DOC), /99%/);
  assert.match(W.oneHtml(DOC, 'AAPL'), /US large growth 90%/);
  assert.match(W.oneHtml(DOC, 'ZZZZ'), /No fit/);
  const h = W.fundsHtml(DOC); assert.ok(h.indexOf("data-fs-a='SPY'") < h.indexOf("data-fs-a='TLT'"));
  const p = W.perfHtml(DOC); assert.ok(p.indexOf("data-fs-a='SPY'") < p.indexOf("data-fs-a='TLT'")); assert.match(p, /-50\.8%/);
  assert.match(W.oneHtml(DOC, 'SPY'), /data-fs-perf='SPY'/); assert.match(W.testHtml(DOC), /held up in both periods/);
});

test('portfolio mix from the saved book, coins named as not covered', () => {
  const raw = JSON.stringify({ name: 'Main', books: { Main: [['SPY', 50], ['BILL', 30], ['BTC', 20]] } });
  const b = W.bookMix(DOC, raw);
  assert.ok(Math.abs(b.cov - 0.8) < 1e-9); assert.deepEqual(b.miss, ['BTC']);
  assert.ok(Math.abs(b.w[6] - 0.375) < 1e-9);
  assert.match(W.bookHtml(DOC, raw), /no fit for BTC/); assert.match(W.bookHtml(DOC, null), /No saved portfolio/);
});

test('drift, the check and wiring', () => {
  assert.equal((W.driftSvg(DOC, 'SPY', 900).match(/data-fs-d=/g) || []).length, 22);
  assert.match(W.driftSvg(DOC, 'AAPL', 900), /150 most traded/);
  assert.match(W.testHtml(DOC), /88%/);
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-fund-style">/);
  for (const id of ['s-look', 's-book', 's-funds', 's-perf', 's-drift', 's-test', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /personal use/);
  assert.match(GO, /id: "STYLE"[^\n]*href: "\/fund-style\.html"/);
});
