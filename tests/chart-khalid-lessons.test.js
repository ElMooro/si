// What the videos in Khalid's brain teach, marked on a stock chart (Khalid, Jan 1 2027 06:04 UTC). The rules themselves are held against
// scripts/khalid_ind/lessons.py in scripts/khalid_ind/run_tests.py (fourteen made-up stocks, every sign on the same day in both).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const T = require('../jh-chart-khalid-lessons.js');
const read = (f) => fs.readFileSync(path.join(__dirname, '..', f), 'utf8');
const DAY = 86400, T0 = Date.UTC(2015, 0, 5) / 1000;
const bar = (i, c, v) => ({ time: T0 + i * DAY, open: c, high: c * 1.005, low: c * 0.995, close: c, volume: v });

test('sliding highs, lows and averages use the last days only', () => {
  const a = [3, 1, 4, 1, 5, 9, 2, 6];
  assert.deepStrictEqual(T.top(a, 3).slice(2), [4, 4, 5, 9, 9, 9]);
  assert.deepStrictEqual(T.low(a, 3).slice(2), [1, 1, 1, 1, 2, 2]);
  assert.ok(Number.isNaN(T.mean(a, 3)[1]) && Math.abs(T.mean(a, 3)[2] - 8 / 3) < 1e-9);
  assert.deepStrictEqual(T.first([1, 1, 0, 0, 1, 0, 0, 0, 0, 1], 3), [0, 9]);
});

test('a quiet stock that runs up on heavy volume in a rising market is a fast run, in a falling one it is nothing', () => {
  const bars = [];
  for (let i = 0; i < 420; i++) { const k = Math.max(0, i - 400); bars.push(bar(i, 40 * (1 + 0.0003 * i + 0.002 * Math.sin(i)) * Math.pow(1.035, k), k ? 3e6 : 1e6)); }
  const up = T.signs(bars, () => 1), down = T.signs(bars, () => 0);
  assert.ok(up.run.length === 1 && up.run[0] > 408);
  assert.strictEqual(down.run.length + down.fresh.length + down.rest.length, 0);
  assert.strictEqual(T.signs(bars, () => null).run.length, 0);                       // no reading of the index, no sign
  assert.strictEqual(T.signs(bars.map((b) => ({ ...b, volume: 1000 })), () => 1).run.length, 0);   // hardly traded: not what was tested
});

test('the state of the S&P 500 is the one of the last session at or before the day', () => {
  const f = T.flags({ d0: 1000, gap: [0].concat(Array(299).fill(1)), is: '0'.repeat(250) + '1'.repeat(50) });
  assert.strictEqual(f(1100), null); assert.strictEqual(f(1249), 0); assert.strictEqual(f(1250), 1);
  assert.strictEqual(f(1303), 1); assert.strictEqual(f(1400), null);                 // stale: no sign rather than a guess
});

test('it is loaded, listed in the Khalid menu and keeps its marks off the bars', () => {
  assert.match(read('jh-chart-khalid.js'), /"jh-chart-khalid-lessons\.js", 2/);
  assert.match(read('jh-chart-khalid-tools.js'), /data-ktool=lessons/);
  const s = read('jh-chart-khalid-lessons.js');
  assert.match(s, /scaleMargins: \{ top: \.01, bottom: \.95 \}/);
  assert.ok(!/arrowUp|arrowDown|aboveBar|belowBar/.test(s));
});
