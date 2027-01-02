import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { API, kit } from '../ui/src/lib/journal.js';
const J = kit(createRequire(import.meta.url)('../../jh-trade-core.js')), f = (i, d, s, q, p) => ({ i, d, s, q, p, f: 0 });
const doc = { version: 4, trades: [{ id: 'a', ticker: 'NVDA', kind: 'stock', direction: 'LONG', fills: [f('1', '2026-01-05', 'B', 10, 100)] }, { id: 'b', ticker: 'BTC', kind: 'coin', direction: 'SHORT', fills: [f('1', '2026-01-05', 'S', 1, 90), f('2', '2026-02-05', 'B', 1, 80)] }, { id: 'c', ticker: 'BRK.B', kind: 'stock', direction: 'LONG', fills: [f('1', '2026-03-05', 'B', 2, 50)] }] };
const spy = [['2026-01-05', 0, 0, 0, 100], ['2026-02-05', 0, 0, 0, 110], ['2026-03-05', 0, 0, 0, 100], ['2026-06-01', 0, 0, 0, 120]];

test('his trades: open ones at the price of now, beside the same dollars in the S&P 500', () => {
  assert.match(API, /^https:\/\/justhodl\.ai\/_door\//);
  const l = J.read(doc, { NVDA: 130 }, spy), by = Object.fromEntries(l.map((z) => [z.t.id, z]));
  assert.equal(by.a.all, 300); assert.equal(by.a.pct, 30); assert.equal(Math.round(by.a.spxPct), 20); assert.equal(by.b.all, 10); assert.equal(by.c.key, 'BRK-B'); assert.equal(by.c.all, null);
  assert.deepEqual(l.map((z) => z.t.id), ['c', 'a', 'b']);
  const t = J.total(l); assert.deepEqual([t.n, t.open, t.won, t.closed, t.all], [3, 2, 1, 1, 310]);
  assert.equal(J.usd(-1234.5, true), '−$1,235'); assert.equal(J.usd(12.5, true), '+$12.50'); assert.equal(J.usd(null), '–'); assert.deepEqual(J.read({ trades: [] }), []);
});
test('the form becomes a trade the store takes, or says what is missing', () => {
  const ok = { kind: 'stock', dir: 'LONG', sym: ' nvda ', d: '2026-12-31', p: '200', q: '$500', stop: '180' }, T = '2027-01-01', { trade } = J.make(ok, T, 1);
  assert.deepEqual([trade.ticker, trade.direction, trade.fills[0].q, trade.fills[0].s, trade.stop, trade.target], ['NVDA', 'LONG', 2.5, 'B', 180, null]);
  for (const bad of [{ sym: '' }, { d: '2027-01-02' }, { p: '' }, { q: '0' }, { stop: 'x' }]) assert.ok(J.make({ ...ok, ...bad }, T, 1).bad, JSON.stringify(bad));
  assert.equal(J.make({ ...ok, kind: 'coin', sym: 'btc-usd' }, T, 1).trade.ticker, 'BTC');
});
test('selling: all of it by default, never more than he holds', () => {
  const z = J.read(doc, {}, null).find((x) => x.t.id === 'a'), T = '2027-01-01';
  const s = J.sell(z, { p: '150', d: T, q: '' }, T, 1).trade; assert.equal(s.id, 'a'); assert.deepEqual([s.fills[1].s, s.fills[1].q], ['S', 10]); assert.equal(J.read({ trades: [s] })[0].all, 500);
  assert.ok(J.sell(z, { p: '150', d: T, q: '11' }, T, 1).bad); assert.ok(J.sell(z, { p: '150', d: '2025-01-01', q: '1' }, T, 1).bad); assert.equal(J.sell(z, { p: '150', d: T, q: '4' }, T, 1).trade.fills[1].q, 4);
});
