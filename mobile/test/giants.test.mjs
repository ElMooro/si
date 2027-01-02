import test from 'node:test';
import assert from 'node:assert/strict';
import * as G from '../ui/src/lib/giants.js';

const cols = ['t', 'name', 'cap', 'dn', 'up_low', 'low_d', 'sq', 'sq_d', 'db', 'db_d', 'db_line', 'db_gap', 'ma', 'ma_gap', 'ma_d', 'pe', 'ord'];
const d = { as_of: '2026-12-31', cols, rows: [['S&P 500', 'S&P 500 index', 6e13, -11, 1e4, '1974-10-03', 0, null, 0, null, null, null, 5000, 40, null, 27, null], ['BIG', 'Big One', 9e11, -35.2, 250, '2009-03-09', 1, '2026-12-11', 0, null, null, null, 90, -4, '2026-11-02', 20, 12],
  ['MID', 'Middle One', 5e10, -62.4, 1100, '1982-07-01', 0, null, 1, '2026-12-18', 50, -3, 60, 10, null, null, -8], ['SML', 'Small One', 9e9, -81, 20, '2026-12-01', 3, '2026-12-18', 0, null, null, null, 30, -50, '2025-02-07', 9, null]],
events: [['2026-12-30', 'BIG', 'dq_up'], ['2026-12-28', 'MID', 'db_form'], ['2026-12-18', 'SML', 'sq_dn'], ['2026-12-18', 'BIG', 'fall30'], ['2026-11-30', 'BIG', 'ma_dn']] };
const l = G.rows(d), by = (t) => l.find((r) => r.t === t);
test('the deepest fall comes first, blanks last, and the index never stands among the companies', () => {
  assert.deepEqual(G.order(G.pick(l, 0, ''), 'dn', true).map((r) => r.t), ['SML', 'MID', 'BIG']); assert.deepEqual(G.pick(l, 2, '').map((r) => r.t), ['BIG', 'MID']);
  assert.deepEqual(G.order(G.pick(l, 0, ''), 'pe', true).map((r) => r.t), ['SML', 'BIG', 'MID']); assert.deepEqual(G.order(G.pick(l, 0, ''), 'pe', false).map((r) => r.t), ['BIG', 'SML', 'MID']);
  assert.deepEqual(G.order(G.pick(l, 0, ''), 'sq', false).map((r) => r.t), ['BIG', 'SML', 'MID']); assert.deepEqual(['d50', 'sq', 'db', 'ma', 'two'].map((k) => G.pick(l, 0, k).map((r) => r.t).join()), ['MID,SML', 'BIG', 'MID', 'BIG,SML', 'BIG']);
});
test('figures and words', () => {
  assert.deepEqual(['Uber Technologies, Inc.', 'The Boeing Company', 'Sandisk Corporation', 'Accenture plc', 'Costco', 'Coca-Cola Co'].map(G.brief), ['Uber Technologies', 'Boeing', 'Sandisk', 'Accenture', 'Costco', 'Coca-Cola']); assert.equal(G.rows({ cols: ['t', 'name'], rows: [['GOOGL', 'Alphabet Inc.'], ['GOOG', 'Alphabet Inc.']] }).length, 1);
  assert.equal(G.say(by('BIG'), 'dn'), '−35.2%'); assert.equal(G.say(by('BIG'), 'up_low'), '+250%'); assert.equal(G.say(by('MID'), 'up_low'), '12.0 times'); assert.equal(G.say(by('MID'), 'pe'), '–'); assert.equal(G.say(by('SML'), 'sq'), 'Broke down');
  assert.equal(G.sub(by('MID'), 'dn'), 'MID, 12.0 times its low'); assert.equal(G.sub(by('BIG'), 'pe'), 'BIG, −35% from its high'); assert.deepEqual(G.signs(by('BIG')), ['Squeeze', 'Under 250-week average']);
  assert.equal(G.head(G.pick(l, 0, ''), l[0], 0), '3 of the 3 companies are down 30% or more from their highest price. Small One fell the most, 81%. 2 trade under their 250-week average.');
  assert.match(G.words(by('MID'), { db: ['2026-10-16', '2026-12-18'] })[0], /forming, with lows around Oct 16 and Dec 18\. .*over \$50\.00, 3\.0% above the price now/);
  assert.deepEqual(G.fresh(d, l).map((x) => [x.r.t, x.k]), [['MID', 'db_form'], ['BIG', 'fall30'], ['SML', 'sq_dn']]);
});
test('the record as price, under its high and on a year; and what came after', () => {
  const w = Array.from({ length: 200 }, (_, i) => new Date(Date.UTC(2023, 0, 6) + i * 7 * 864e5).toISOString().slice(0, 10)), c = w.map((_, i) => (i < 150 ? 100 + i : 125)), x = { w: [w, c] };
  assert.equal(G.long(x, 'price', 'All').length, 200); assert.equal(G.long(x, 'high', 'All').at(-1)[1].toFixed(1), (100 * (125 / 249 - 1)).toFixed(1)); assert.ok(G.long(x, 'year', 'All').length < 150); assert.ok(G.long(x, 'price', '1Y').length < 55);
  const y = { ret: 40, sp: 20 }, a = G.after({ recovery: [{ fall: 50, y1: { back: 7 }, y5: { back: 40, n: 900 } }], signals: [{ verdict: 'none' }], crises: ['1998', '2008', '2019'].map((id) => ({ id, rows: [{ id: 'fall50', y1: y, worse: { more20: 30 } }] })) });
  assert.equal(a.crises.length, 3); assert.equal(a.back[0].y5, 40); assert.match(a.said, /^None of the 1 signals/);
});
