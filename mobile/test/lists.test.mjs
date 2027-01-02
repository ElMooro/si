import test from 'node:test';
import assert from 'node:assert/strict';
import * as L from '../ui/src/lib/lists.js';

const d = { groups: [['CO', 'Your color tags'], ['GL', 'Global liquidity'], ['ST', 'Stocks and portfolios']], lists: [
  { id: '20077791', n: 'Red list', g: 'CO', v: 60, a: 50, b: 20, sp: [1, 2], ans: [1, 0, 'The red list is lit'] },
  { id: '1', n: 'HQM yield - PREDICT FUTURE LIQUIDITY', g: 'GL', v: 76, a: 83, b: 28, sp: [], ans: [1, 0, 'The quality bond yield is rising'] },
  { id: '2', n: 'Breadth: leads the Market', g: 'GL', v: 31, a: 80, sp: [] }, { id: '3', n: 'Ai stocks', g: 'GL', v: null, sp: [] }] };
test('lists: colors apart, his names whole, sorted by what moved', () => {
  const l = L.rows(d); assert.deepEqual([l[1].title, l[1].words], ['HQM yield', 'Predict future liquidity']); assert.deepEqual(L.split('3X ETF'), ['3X ETF', '']); assert.equal(l[0].color[1], 'red'); assert.equal(L.COLORS[0][1], 'red');
  assert.deepEqual(L.pick(l).map((x) => x.id), ['2', '1', '3']); assert.deepEqual(L.pick(l, { by: 'low' }).map((x) => x.id), ['2', '1', '3']); assert.deepEqual(L.pick(l, { q: 'bond ris' }).map((x) => x.id), ['1']); assert.deepEqual(L.groups(d, l), [['GL', 'Global liquidity']]);
});
test('one list: weeks, changes in their own unit, the S&P 500 on top', () => {
  assert.deepEqual(L.line({ hist: { d0: 20089, g: [null, 5, 9] } }), [['2025-01-08', 5], ['2025-01-15', 9]]);
  assert.equal(L.change({ q: -10.46, u: 0 }, 'q'), '−10.5%'); assert.equal(L.change({ q: 0.283, u: 1 }, 'q'), '+0.28'); assert.equal(L.change({ q: null }, 'q'), ''); assert.equal(L.change({ q: 2345.6, u: 0 }, 'q'), '+2,346%');
  const r = { rows: [{ s: 'A', n: 'a', z: -1 }, { s: 'B', n: 'b', z: 2 }, { s: 'C', n: 'c', z: null }] }; assert.deepEqual(L.tickers(r, 'up').map((x) => x.s), ['B']); assert.deepEqual(L.tickers(r).map((x) => x.s), ['A', 'B', 'C']);
  const s = Array.from({ length: 60 }, (_, i) => 100 + i); assert.equal(L.spx({ s: { spx: s } }).y.toFixed(1), '48.6'); assert.equal(L.spx(null), null);
  assert.deepEqual(L.beats('.gi'), [null, 0, 1]); assert.equal(L.code('FRED:WALCL-FRED:RRPONTSYD'), 'Your formula'); assert.equal(L.code('TVC:US10Y'), 'US10Y'); assert.equal(L.single('FRED:A-FRED:B'), false); assert.equal(L.single('NASDAQ:GOGO'), true);
});
test('a ticker of his own: its file and its line', () => {
  assert.match(L.shard('FRED:WALCL'), /^data\/watch-barometers\/s\/[0-9a-f]{2}\.json$/); const n = 120, d = { X: { n: 'x', u: '%', d: [20000, ...Array(n - 1).fill(7)], v: Array.from({ length: n }, (_, i) => i) } };
  assert.equal(L.own(d, 'X').v.length, n); assert.ok(L.own(d, 'X', true).v.every((p) => p[1] >= 51 && p[1] <= 53)); assert.equal(L.own(d, 'Y'), null); assert.equal(L.own({ A: { u: 'Mil. of U.S. $', d: [1, 7], v: [2, 3] } }, 'A').v[1][1], 3e6); assert.equal(L.level(6.64e12), '6.64 T'); assert.equal(L.level(-0.1234), '−0.1234');
});
test('beside the S&P 500, however the chart spells it', async () => { const V = await import('../ui/src/lib/views.js'); assert.match(V.together(['^GSPC', 'fred:WALCL']), /g=px%3A%5EGSPC&g=sr%3AFRED%3AWALCL$/); });
