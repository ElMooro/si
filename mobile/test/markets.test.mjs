import test from 'node:test';
import assert from 'node:assert/strict';
import * as K from '../ui/src/lib/marks.js';

test('dollars come in millions and are said in their own size', () => {
  assert.equal(K.money(30347), '+$30.3 B'); assert.equal(K.money(-4.3), '−$4.3 M'); assert.equal(K.money(313854), '+$314 B'); assert.equal(K.money(74027901, false), '$74.0 T'); assert.equal(K.money(999.7), '+$1.0 B'); assert.equal(K.money(0), '$0 M'); assert.equal(K.money(null), '–');
});
test('a fall: up, fell less, fell harder, each in its own order', () => {
  const l = [['cash', 0.8], ['gold', -11.3], ['tech', -24.8], ['staples', 7.5], ['yen', -2.4], ['coin', -48.3], ['new', null]].map(([n, v]) => ({ n, v })), m = K.parts(l, (r) => r.v, -11.6);
  assert.deepEqual(m.up.map((r) => r.n), ['staples', 'cash']); assert.deepEqual(m.less.map((r) => r.n), ['yen', 'gold']); assert.deepEqual(m.more.map((r) => r.n), ['coin', 'tech']);
  assert.equal(K.side(-11.6, -11.6), 'less');
  assert.match(K.fallSaid({ on: true, now: ['2026-12-31', 1, -7.05], high: ['2026-10-06', 1] }), /7\.\d% under its high of October 6/);
});
test('leaders first, what has no figure last, and one wild move does not flatten the rest', () => {
  assert.deepEqual(K.ranked([{ v: 1 }, { v: null }, { v: 3 }, { v: -2 }], (r) => r.v).map((r) => r.v), [3, 1, -2, null]);
  assert.equal(K.full([1, -2, 2, 2, 1, 1, 2, 2, 2, 2, 90]), 2); assert.equal(K.full([]), 1); assert.equal(K.share(90, 2), 50); assert.equal(K.share(0, 2), 1.5);
});
test('the best and the worst class of each year', () => {
  const r = (n, s, a) => ({ n, s, y: [2024, a] }), w = K.winners([r('S&P 500', '^GSPC', [25, -18]), r('Gold', 'GLD', [27, 0]), r('Bonds', 'AGG', [1, -13]), r('Oil', 'CL', [-5, 40]), r('Cash', 'BIL', [5, 2])]);
  assert.deepEqual(w.map((x) => [x.y, x.best[0], x.worst[0], x.sp[1]]), [[2025, 'Oil', 'S&P 500', -18], [2024, 'Gold', 'Oil', 25]]);
});
test('bond indexes: spreads in points, a wider one is red', () => {
  assert.equal(K.level('oas', 352), '3.52%'); assert.equal(K.level('ey', 5.99), '5.99%'); assert.equal(K.bp(-16), '−0.16'); assert.equal(K.bp(0.2), 'no change'); assert.equal(K.tone(12), 'dn'); assert.equal(K.tone(-12), 'up'); assert.equal(K.tone(0), '');
  assert.equal(K.standing({ rank: 27.2, from: '1996' }), 'Tighter than 73% of its days since 1996'); assert.equal(K.standing({ rank: 99, from: '1998' }), 'Among the widest since 1998');
  assert.deepEqual(K.months(['2024-11', [1, null, 3]]), [['2024-11-28', 1], ['2025-01-28', 3]]);
  const y = K.months(['2023-01', [100, ...Array(11).fill(null), 110]], true, true); assert.equal(y.length, 1); assert.equal(y[0][0], '2024-01-28'); assert.ok(Math.abs(y[0][1] - 10) < 1e-9);
});
test('futures: where the speculators stand', () => { assert.deepEqual([95, 70, 50, 20, 1].map(K.stance), ['Crowded long', 'Leaning long', 'In the middle', 'Leaning short', 'Crowded short']); });
test('what a market is measured by is said short', () => { assert.deepEqual(['its 8 largest listed companies, by market value', 'ECH (US-listed fund, in dollars)', 'BIST 100', null].map(K.gauge), ['Its 8 largest companies', 'US-listed fund ECH', 'BIST 100', '']); });
