import test from 'node:test';
import assert from 'node:assert/strict';
import { build } from '../ui/src/lib/world.js';

const land = (i, x = {}) => ({ iso3: 'L' + i, name: 'Land ' + i, region: 'eur', tier: 'dm', stock: { sym: 'S' + i, name: 'Index', basis: 'index', date: '2026-12-31', usd: { '1D': 1.234, '1M': -2 }, loc: { '1D': 1 }, under_high: 3.14, spark: Array.from({ length: 12 }, (_, n) => 50 + n) }, ...x });
const doc = (l) => ({ as_of: { stocks: '2026-12-31' }, countries: l, world: { usd: { '1D': 0.5 } }, benchmarks: [{ name: 'Developed', usd: { '1D': 1 } }, { name: 'None' }], regions: [{ id: 'eur', n: 30, avg: { '1D': 1 } }] });
test('the desk as the phone shows it, a late bond left out', () => {
  const l = Array.from({ length: 31 }, (_, i) => land(i)); l[0].iso3 = 'USA'; l[1].bond = { y10: 4.567, chg: { '1M': 12.4 }, rating: 'A' }; l[2].bond = { y10: 9, late: true };
  const d = build(doc(l)), r = d.rows[1];
  assert.deepEqual([d.d, d.rows.length, r.g, r.l[0], r.u[0], r.hi, r.sp.length, r.sp[1]], ['2026-12-31', 31, 'Europe', 1, 1.23, 3.1, 6, 104]);
  assert.deepEqual([r.y10, r.y10m, r.rate, d.rows[2].y10], [4.57, 12, 'A', undefined]); assert.deepEqual(d.sides.map((x) => x[0]), ['Developed']); assert.equal(d.regions[0][0], 'Europe');
});
test('half a document is no document', () => { assert.equal(build(null), null); assert.equal(build(doc([land(1)])), null); assert.equal(build(doc(Array.from({ length: 40 }, (_, i) => land(i)))), null); });
