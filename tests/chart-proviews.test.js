// Khalid, Dec 22 2026 04:33 UTC: "Any other charting tool that hedge funds and institutional investors , bloomberg terminal use
// that my system dont have add especially the popular ones". jh-chart-proviews.js adds Bloomberg's rotation graph (RRG), seasonal
// years (SEAG), regression (HRA), Market Profile (TPO) and the session volume profile to chart.html. The maths was also checked
// against independent pandas / numpy code on SPY and XLK since 1998 (identical to 1e-9).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const root = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(root, f), 'utf8');
const M = require('../jh-chart-proviews.js');
const T0 = Date.UTC(2024, 0, 1) / 1000; // a Monday
const day = (i) => T0 + i * 86400;

test('weeks run Monday to Sunday and keep the last close', () => {
  const bars = [0, 1, 4, 6, 7, 11].map((i, k) => ({ time: day(i), close: 10 + k }));
  const w = M.toWeekly(bars);
  assert.deepStrictEqual(w.map((x) => x.close), [13, 15]);
  assert.strictEqual(w[0].time, day(6));
});

test('RS-Ratio and RS-Momentum are 14-week z-scores around 100', () => {
  const p = [], b = [];
  for (let i = 0; i < 60; i++) { p.push(100 * Math.pow(1.01, i) * (1 + 0.02 * Math.sin(i))); b.push(100 * Math.pow(1.005, i)); }
  const c = M.rrgCalc(p, b, 14);
  assert.strictEqual(c.ratio[12], null);
  const rs = p.map((x, i) => 100 * x / b[i]), w = rs.slice(46, 60), m = w.reduce((a, x) => a + x, 0) / 14;
  const sd = Math.sqrt(w.reduce((a, x) => a + (x - m) * (x - m), 0) / 13);
  assert.ok(Math.abs(c.ratio[59] - (100 + (rs[59] - m) / sd)) < 1e-12);
  assert.ok(c.mom[59] > 90 && c.mom[59] < 110);
  assert.strictEqual(M.quadrant(101, 99), 'Weakening');
  assert.strictEqual(M.quadrant(99, 101), 'Improving');
});

test('regression gives beta, Bloomberg adjusted beta and alpha', () => {
  const rows = [];
  for (let i = 0; i < 40; i++) { const x = Math.sin(i) / 50; rows.push({ time: day(i), x, y: 0.001 + 1.5 * x }); }
  const R = M.regression(rows, 52);
  assert.ok(Math.abs(R.beta - 1.5) < 1e-12);
  assert.ok(Math.abs(R.adjBeta - (0.67 * 1.5 + 0.33)) < 1e-12);
  assert.ok(Math.abs(R.alphaYear - 0.052) < 1e-12);
  assert.ok(Math.abs(R.r2 - 1) < 1e-12);
});

test('seasonal years measure each year from the last close of the year before', () => {
  const bars = [];
  const add = (y, m, d, c) => bars.push({ time: Date.UTC(y, m, d) / 1000, close: c });
  add(2021, 11, 31, 100); add(2022, 0, 3, 101); add(2022, 5, 1, 90); add(2022, 11, 30, 110);
  add(2023, 0, 3, 111); add(2023, 11, 29, 99); add(2024, 0, 2, 100); add(2024, 2, 1, 105);
  const S = M.seasonal(bars, 10);
  assert.deepStrictEqual(S.used, [2022, 2023]);
  assert.ok(Math.abs(S.years[2022].ret - 0.10) < 1e-12);
  assert.ok(Math.abs(S.years[2023].ret - (99 / 110 - 1)) < 1e-12);
  assert.strictEqual(S.current.year, 2024);
  assert.ok(Math.abs(S.stats.curYtd - (105 / 99 - 1)) < 1e-12);
  assert.strictEqual(S.years[2021].partialStart, true);
});

test('value area follows the CBOT two-row rule', () => {
  const va = M.valueArea([1, 2, 3, 5, 8, 6, 4, 2, 1], 4, 0.7);
  assert.deepStrictEqual([va.lo, va.hi], [2, 6]);
  assert.strictEqual(M.pocOf([1, 3, 3, 1]), 1);
});

test('TPO counts each period once per price row it touched, volume profile spreads volume', () => {
  const bars = [
    { time: day(0), high: 10.9, low: 10.0, volume: 100 },
    { time: day(1), high: 11.9, low: 10.5, volume: 300 },
    { time: day(2), high: 11.4, low: 11.0, volume: 200 }
  ];
  const T = M.tpoProfile(bars, 0.5, { ib: true });
  assert.deepStrictEqual(T.counts, [1, 2, 2, 1]);
  assert.strictEqual(T.ibHi, 11.9); assert.strictEqual(T.ibLo, 10.0);
  const V = M.volumeProfile(bars, 0.5);
  assert.ok(Math.abs(V.counts.reduce((a, x) => a + x, 0) - 600) < 1e-9);
  assert.strictEqual(V.poc, 2);
  assert.strictEqual(M.sessionKind(bars), 'month');
  assert.strictEqual(M.niceTick(37, 40), 1);
});

test('wired into chart.html, the Analysis menu and GO without touching chart.html', () => {
  const q = read('jh-chart-quant.js');
  assert.ok(q.includes('/jh-chart-proviews.js?v='));
  const go = read('jh-chart-bbgo.js');
  ['RRG', 'SEAG', 'HRA', 'TPO', 'SVP'].forEach((id) => assert.ok(go.includes('{ id: "' + id + '"'), id));
  assert.ok(go.includes('ctx.jhProViews.open(spec.pv)'));
  const pv = read('jh-chart-proviews.js');
  assert.ok(pv.includes('button[data-d=season]'));
  assert.ok(pv.includes('"Market Profile (TPO)"') && pv.includes('"Session volume profile"'));
  assert.ok(!read('chart.html').includes('jh-chart-proviews'));
});
