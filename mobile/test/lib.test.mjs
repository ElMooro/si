import test from 'node:test';
import assert from 'node:assert/strict';
import { findUrl, firstWords, nameOf } from '../ui/src/lib/xposts.js';
import { sma, ema, boll, rsi, macd, yoy, copp, zToDate, yoyZ, heikin, against } from '../ui/src/lib/maths.js';
const close = (a, b, e = 1e-6) => assert.ok(Math.abs(a - b) < e, `${a} is not ${b}`);
test('averages wait for enough bars', () => { assert.deepEqual(sma([1, 2, 3, 4], 3), [null, null, 2, 3]); assert.deepEqual(ema([1, 2, 3, 4], 3), [null, null, 2, 3]); });
test('Bollinger uses the population deviation', () => { const b = boll([2, 4, 4, 4, 5, 5, 7, 9], 8, 2)[7]; assert.deepEqual(b, [9, 5, 1]); });
test('RSI agrees with Wilder\'s worked example', () => {
  const x = [44.34, 44.09, 44.15, 43.61, 44.33, 44.83, 45.10, 45.42, 45.84, 46.08, 45.89, 46.03, 45.61, 46.28, 46.28, 46.00, 46.03, 46.41, 46.22, 45.64];
  const r = rsi(x); assert.equal(r[13], null); close(r[14], 70.46, 0.1); close(r[15], 66.25, 0.1); close(r[19], 57.92, 0.1);
});
test('MACD has a signal only after both averages', () => { const m = macd(Array.from({ length: 60 }, (_, i) => i)); assert.equal(m[32], null); assert.ok(m[33]); close(m[59][0], 7, 0.01); });
test('change from a year ago needs a bar a year back', () => {
  const D = 86400, bars = Array.from({ length: 800 }, (_, i) => ({ time: i * D, close: 100 + i }));
  const y = yoy(bars); assert.equal(y[0].time, 366 * D); close(y[0].value, 366 / 100 * 100 - 0 - (366 - 365.25 < 1 ? 0 : 0), 1.5);
  assert.equal(yoy(bars.slice(0, 200)).length, 0);
});
test('Heikin-Ashi keeps every bar', () => { const h = heikin([{ time: 1, open: 1, high: 3, low: 1, close: 2 }, { time: 2, open: 2, high: 4, low: 2, close: 4 }]); assert.equal(h.length, 2); close(h[1].close, 3); });
test('strength starts at 100', () => { const r = against([{ time: 1, close: 10 }, { time: 2, close: 12 }], [{ time: 1, close: 5 }, { time: 2, close: 5 }]); assert.equal(r[0].value, 100); close(r[1].value, 120); });
test('Coppock curve: monthly bars, 14 and 11 months back, weighted over 10 months (as chart.html\'s Copp)', () => {
  const mb = Array.from({ length: 40 }, (_, i) => ({ time: Date.UTC(2020, i, 1) / 1000, close: 100 * 1.01 ** i }));
  const c = copp(mb);
  assert.equal(c.length, 40 - 14 - 9);                              // first point needs 14 months back, then 9 more months of history
  assert.equal(c[0].time, Date.UTC(2020, 23, 1) / 1000);
  const want = (1.01 ** 14 - 1) * 100 + (1.01 ** 11 - 1) * 100;      // steady growth: the same sum every month, so the weighted mean equals it
  assert.ok(Math.abs(c[0].value - want) < 1e-9);
  assert.equal(copp(mb.slice(0, 20)).length, 0);
});
test('Z-score and YoY Z-score to date (as chart.html\'s Z and YoY Z): prices against their own trend, from 5 years on, no look-ahead', () => {
  const D = 86400, b = Array.from({ length: 3000 }, (_, i) => ({ time: i * D, close: 100 * Math.exp(0.0003 * i) * (1 + 0.05 * Math.sin(i / 90)) }));
  const z = zToDate(b); assert.equal(z[0].time, 1826 * D);
  const early = zToDate(b.slice(0, 2500)); assert.equal(early[early.length - 1].value, z[early.length - 1].value);
  assert.ok(z.every((p) => Math.abs(p.value) < 4));
  const y = yoyZ(b); assert.ok(y.length > 100 && y[0].time >= (366 + 1826) * D - D);
});

test('a post he sent is found again on X by its first words under his name', () => {
  assert.equal(firstWords('\n "Jobs" are slowing https://x.y now\nSource: BLS'), 'Jobs are slowing now');
  assert.ok(firstWords('word '.repeat(40)).length <= 60);
  assert.equal(findUrl({ x: 'Jobs are slowing' }, 'someone'), 'https://x.com/search?q=from%3Asomeone%20%22Jobs%20are%20slowing%22&f=live');
  assert.equal(nameOf('https://x.com/SomeOne'), 'SomeOne'); assert.equal(nameOf('@a_b'), 'a_b'); assert.equal(nameOf('not a name'), '');
});

test('launchFit leaves a coin launch spike off the scale and names its years; ordinary lines untouched', async () => {
  const { launchFit } = await import('../ui/src/lib/maths.js');
  const m = (n) => Date.UTC(2010, 6 + n, 1) / 1000, spike = [], calm = [];
  for (let n = 0; n < 200; n++) { spike.push({ time: m(n), value: n < 14 ? 206587 * Math.exp(-n / 3) : 80 * Math.sin(n / 9) }); calm.push({ time: m(n), value: 20 * Math.sin(n / 7) }); }
  const f = launchFit(spike);
  assert.ok(f && f.hi < 200 && f.lo < -70, JSON.stringify(f));
  assert.equal(f.years, '2010-2011');
  assert.equal(launchFit(calm), null);
  assert.equal(launchFit(spike, m(120)), null);
});

test('ROC set and risk-adjusted momentum use only bars up to each bar', async () => {
  const { rocSet, riskMom } = await import('../ui/src/lib/maths.js');
  const bars = []; let p = 100; for (let i = 0; i < 900; i++) { p *= 1 + 0.01 * Math.sin(i / 23) + 0.002 * Math.cos(i / 5); bars.push({ time: 86400 * (10000 + i * 1.45 | 0), close: p }); }
  for (const f of [rocSet, riskMom]) { const a = f(bars), b = f(bars.slice(0, 600)); for (let i = 300; i < 600; i += 11) { assert.deepEqual(a[i], b[i]); } assert.ok(a.some((x) => x.st === 1) && a.some((x) => x.st === -1)); }
});
