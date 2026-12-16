'use strict';
// Khalid, 2026-12-16 03:46 UTC: "Do deep research and improve chart-pro chart, my second chart bloomberg quality"
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const SRC = fs.readFileSync(path.join(R, 'jh-chart-pro-bbg.js'), 'utf8');
const DOCK = fs.readFileSync(path.join(R, 'jh-chart-pro-dock.js'), 'utf8');

function load() {
  const el = () => ({ style: {}, dataset: {}, classList: { add() {}, toggle() {} }, appendChild() {}, addEventListener() {}, querySelector: () => null, querySelectorAll: () => [] });
  const ctx = {
    Math, Date, Object, Array, String, Number, Promise, isFinite, isNaN, JSON,
    setInterval: () => 0, setTimeout: () => 0, requestAnimationFrame: () => 0,
    localStorage: { getItem: () => null, setItem() {} },
    getComputedStyle: () => ({ position: 'relative' }),
    fetch: () => Promise.reject(new Error('offline')),
    document: { head: el(), documentElement: el(), createElement: el, querySelectorAll: () => [], getElementById: () => null },
    State: { activeChartPane: 0, tf: { span: 'day', mult: 1, days: 250 } },
    ChartSync: { charts: new Map() },
  };
  ctx.window = ctx; ctx.addEventListener = () => {};
  vm.runInNewContext(SRC, ctx);
  return ctx.jhProBbg;
}
const day = (s) => Date.parse(s + 'T00:00:00Z') / 1000;

test('the dock loads the Bloomberg helper on chart-pro, and it keeps its own colours', () => {
  assert.match(DOCK, /"jh-chart-pro-bbg"/);
  assert.match(SRC, /jh-reskin-skip/);
  // the look Khalid set stays: the helper never restyles the candles or the background
  assert.doesNotMatch(SRC, /applyOptions\(\s*\{\s*(layout|upColor|downColor|wickUpColor)/);
  assert.doesNotMatch(SRC, /\.jhr-wrap[^{]*\{(?!display:none)/);
});

test('the range read gives last price, high and low with their dates, average and change', () => {
  const B = load();
  const bars = [
    { time: '2025-01-02', open: 10, high: 11, low: 9, close: 10 },
    { time: '2025-01-03', open: 10, high: 14, low: 10, close: 13 },
    { time: '2025-01-06', open: 13, high: 13, low: 7, close: 8 },
    { time: '2025-01-07', open: 8, high: 12, low: 8, close: 12 },
  ];
  const s = B.rangeStats(bars, 0, 3);
  assert.equal(s.last, 12);
  assert.equal(s.high, 14); assert.equal(s.highT, day('2025-01-03'));
  assert.equal(s.low, 7); assert.equal(s.lowT, day('2025-01-06'));
  assert.equal(s.avg, (10 + 13 + 8 + 12) / 4);
  assert.equal(s.chg, 2); assert.ok(Math.abs(s.pct - 20) < 1e-9);
  // only the visible bars count, and a range past the data is clamped
  const t = B.rangeStats(bars, 1.4, 99);
  assert.equal(t.first, 8); assert.equal(t.high, 13); assert.equal(t.last, 12);
});

test('the range read works on line data and on time stamps in seconds', () => {
  const B = load();
  const bars = [{ time: day('2024-03-01'), value: 5 }, { time: day('2024-03-04'), value: 4 }, { time: day('2024-03-05'), value: 6 }];
  const s = B.rangeStats(bars, 0, 2);
  assert.equal(s.high, 6); assert.equal(s.low, 4); assert.equal(s.lowT, day('2024-03-04'));
});

test('range buttons start where Bloomberg starts them', () => {
  const B = load();
  const last = day('2026-12-15');
  assert.equal(B.presetStart('YTD', last), day('2026-01-01'));
  assert.equal(B.presetStart('1Y', last), last - 365 * 86400);
  assert.equal(B.presetStart('20Y', last), last - 7305 * 86400);
  assert.equal(B.presetStart('MAX', last), null);
});

test('recession bands come from USREC months; the first bar inside a band is found by date', () => {
  const B = load();
  const obs = [['2007-11-01', 0], ['2007-12-01', 0], ['2008-01-01', 1], ['2008-02-01', 1], ['2009-06-01', 1], ['2009-07-01', 0], ['2020-03-01', 1], ['2020-04-01', 1], ['2020-05-01', 0]];
  const p = B.periodsFromObs(obs);
  assert.equal(p.length, 2);
  assert.equal(p[0][0], day('2008-01-01')); assert.equal(p[0][1], day('2009-07-01'));
  assert.equal(p[1][0], day('2020-03-01')); assert.equal(p[1][1], day('2020-05-01'));
  const bars = ['2019-12-31', '2020-02-28', '2020-03-02', '2020-04-30', '2020-05-01'].map(t => ({ time: t, close: 1 }));
  assert.equal(B.indexAt(bars, day('2020-03-01')), 2);
  assert.equal(B.indexAt(bars, day('2020-05-01')), 4);
  assert.equal(B.indexAt(bars, day('2030-01-01')), 5);
});

test('times in every shape lightweight-charts takes are read the same', () => {
  const B = load();
  const s = day('2021-06-30');
  assert.equal(B.toSec('2021-06-30'), s);
  assert.equal(B.toSec(s), s);
  assert.equal(B.toSec(s * 1000), s);
  assert.equal(B.toSec({ year: 2021, month: 6, day: 30 }), s);
});
