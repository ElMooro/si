'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const B = require('../jh-strategy-backtest.js');

function days(n, start, f) {
  const out = []; let d = new Date(start + 'T00:00:00Z'), i = 0;
  while (out.length < n) { const w = d.getUTCDay(); if (w !== 0 && w !== 6) { out.push({ d: d.toISOString().slice(0, 10), c: f(out.length) }); } d = new Date(d.getTime() + 864e5); i++; }
  return out;
}

test('buy and hold compounds exactly and reports a full year return', () => {
  const bars = days(252 * 4 + 1, '2000-01-03', (i) => 100 * Math.pow(1.0004, i));
  const r = B.run(bars, { rule: 'hold' });
  assert.ok(r.ok);
  assert.ok(Math.abs(r.equity[r.equity.length - 1] - Math.pow(1.0004, bars.length - 1)) < 1e-9);
  assert.strictEqual(r.stats.max_dd_pct, 0);
  assert.strictEqual(r.stats.in_market_pct, 100);
  assert.strictEqual(r.trades.length, 1);
  assert.ok(r.trades[0].open);
});

test('a signal at one close earns only from the next day (no look-ahead)', () => {
  // flat, then a single jump day; the moving-average rule turns on only at the jump's close
  const bars = days(60, '2001-01-02', (i) => (i < 40 ? 100 : 120));
  const r = B.run(bars, { rule: 'ma', params: [10] });
  assert.ok(r.ok);
  // the jump happened while the rule was still out, so it must not be captured
  assert.ok(Math.abs(r.equity[r.equity.length - 1] - 1) < 1e-12, 'jump captured => look-ahead');
  const h = B.run(bars, { rule: 'hold' });
  assert.ok(Math.abs(h.equity[h.equity.length - 1] - 1.2) < 1e-9);
});

test('trading cost is charged on each switch', () => {
  const bars = days(80, '2002-01-02', (i) => 100 + (i % 2));
  const a = B.run(bars, { rule: 'ma', params: [2], cost_bps: 0 });
  const b = B.run(bars, { rule: 'ma', params: [2], cost_bps: 50 });
  assert.ok(a.stats.switches > 4);
  assert.ok(b.equity[b.equity.length - 1] < a.equity[a.equity.length - 1]);
});

test('worst fall has its start, low and recovery dates', () => {
  const bars = days(100, '2003-01-02', (i) => (i < 30 ? 100 + i : i < 50 ? 129 - 2 * (i - 29) : 89 + 3 * (i - 49)));
  const r = B.run(bars, { rule: 'hold' });
  assert.strictEqual(r.stats.max_dd_peak, bars[29].d);
  assert.strictEqual(r.stats.max_dd_low, bars[49].d);
  assert.ok(Math.abs(r.stats.max_dd_pct - 100 * (89 / 129 - 1)) < 1e-9);
  assert.ok(r.stats.max_dd_recovered > r.stats.max_dd_low);
});

test('start date warms the rule on earlier history and every rule runs', () => {
  const bars = days(252 * 12, '1994-01-03', (i) => 100 * Math.exp(0.0003 * i + 0.08 * Math.sin(i / 90)));
  for (const k of B.ORDER) {
    const r = B.run(bars, { rule: k, start: '1996-01-01', cost_bps: 5 });
    assert.ok(r.ok, k);
    assert.ok(r.first <= '1996-01-01' && r.first >= '1995-12-27', k + ' ' + r.first);
    assert.ok(isFinite(r.stats.cagr_pct), k);
    assert.ok(Object.keys(r.stats.by_year)[0] === '1996', k);
  }
  const ma = B.run(bars, { rule: 'ma', params: [200], start: '1996-01-01' });
  assert.ok(ma.stats.in_market_pct > 0 && ma.stats.in_market_pct < 100);
  const cmp = B.compare(bars, { start: '1996-01-01' });
  assert.strictEqual(cmp[0].rule, 'hold');
  assert.strictEqual(cmp.length, B.ORDER.length);
});

test('momentum flips only at month ends', () => {
  const bars = days(252 * 3, '2005-01-03', (i) => 100 + 20 * Math.sin(i / 60));
  const d = bars.map((b) => b.d), c = bars.map((b) => b.c);
  const pos = B.positions(d, c, 'mom', [12]);
  for (let i = 1; i < pos.length; i++) {
    if (pos[i] !== pos[i - 1]) assert.ok(i === pos.length - 1 || d[i + 1].slice(0, 7) !== d[i].slice(0, 7), 'switch mid-month ' + d[i]);
  }
});

test('reads the site bar formats', () => {
  assert.deepStrictEqual(B.toBars({ bars: [{ time: 1704153600, close: 10 }, { date: '2024-01-03', close: 11 }] }).map((b) => b.d), ['2024-01-02', '2024-01-03']);
  const y = { chart: { result: [{ timestamp: [1704205800, 1704292200], indicators: { quote: [{ close: [470.1, null] }] } }] } };
  assert.deepStrictEqual(B.toBars(y), [{ d: '2024-01-02', c: 470.1 }]);
  assert.strictEqual(B.toBars([[1704153600000, 1, 2, 0.5, 1.5, 9]])[0].c, 1.5);
  assert.strictEqual(B.run([], {}).ok, false);
});

test('page wiring: page loads the module, GO lists BTST', () => {
  const html = fs.readFileSync(path.join(__dirname, '..', 'strategy-backtest.html'), 'utf8');
  assert.match(html, /<script src="\/jh-strategy-backtest\.js\?v=\d+"><\/script>/);
  for (const id of ['bt-eq', 'bt-dd', 'bt-cmp', 'bt-years', 'bt-months', 'bt-trades', 'bt-ybar']) assert.ok(html.includes('id="' + id + '"'), id);
  assert.ok(!html.includes('[object Object]') && !html.includes('undefined%'));
  const go = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-bbgo.js'), 'utf8');
  assert.match(go, /id: "BTST"[^}]*href: "\/strategy-backtest\.html"/);
});
