import test from 'node:test';
import assert from 'node:assert/strict';
import * as K from '../ui/src/lib/marks.js';
import * as S from '../ui/src/lib/shares.js';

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
test('a stock: each figure in its own words, the good way green', () => {
  assert.deepEqual([S.say('fpe', 21.34), S.say('dy', 1.234), S.say('rev', -12), S.say('ins', -2.04), S.say('ins', 0), S.say('votes', 3), S.say('beat', 1), S.say('beat', 7), S.say('days', 2.5), S.say('eps', 12345), S.say('nm', null)], ['21.3×', '1.23%', '−12.0%', '−$2.0 M', 'none', '+3', '1 quarter', '7 or more', '2.5 days', '+12,345%', '–']);
  assert.deepEqual([S.hue('rev', 5), S.hue('rev', -5), S.hue('fpe', 5), S.hue('short', 9)], ['up', 'dn', '', '']);
  for (const k of [...S.LIST, ...S.GROUPS.flatMap((g) => g[1])]) assert.ok(S.META[k], k);
  const d = { cols: ['fpe', 'dy'], mid: [18, 1.5], whole: { fpe: 22 } }; assert.equal(S.index(d, 'fpe').v, 22); assert.equal(S.index(d, 'dy').v, 1.5);
});
test('a country: its figure, the year before and its shade on the map', () => {
  assert.deepEqual([S.land('gdp', 2.3), S.land('rate', 4.125), S.land('cli', 100.94), S.land('cons', 11), S.land('real', -1.5), S.land('gdp', undefined)], ['+2.3%', '4.13%', '100.9', '11 of 100', '−1.5%', '–']);
  assert.equal(S.quarter('2026-Q3'), 'third quarter of 2026'); assert.equal(S.beside('rate', { rate: 3, rw: 3 }), 'Same as a year ago'); assert.equal(S.beside('rate', { rate: 2.5, eur: true }), 'European Central Bank');
  assert.equal(S.shade('gdp', undefined, []), null); assert.notEqual(S.shade('gdp', 3, []), S.shade('gdp', -3, []));
});
