// The words and sums of the repo market and the Fed (ui/src/lib/fed.js).
import test from 'node:test';
import assert from 'node:assert/strict';
import * as F from '../ui/src/lib/fed.js';

test('amounts are said whole and short', () => {
  assert.equal(F.bil(20.5), '$20.5 billion'); assert.equal(F.bil(0), '$0'); assert.equal(F.bil(0.3465), '$347 million'); assert.equal(F.bil(null), '–'); assert.equal(F.bil(6483.15), '$6.48 trillion');
  assert.equal(F.tiny(13.065), '$13.1 B'); assert.equal(F.tiny(0.007), '$7 M'); assert.equal(F.tiny(958.8), '$959 B'); assert.equal(F.moved(-1.2), '−$1.2 B'); assert.equal(F.moved(2.8), '+$2.8 B'); assert.equal(F.moved(0), 'no change');
  assert.equal(F.points(17), '+0.17'); assert.equal(F.points(-4), '−0.04'); assert.equal(F.points(309, false), '3.09'); assert.equal(F.unit('bp', 9), '+0.09'); assert.equal(F.unit('$bn', 3247), '$3.25 T');
});
test('a weekly line is dated, and against the year before', () => {
  const l = { from: '2024-01-03', v: Array.from({ length: 54 }, (_, i) => i) };
  assert.deepEqual(F.weekly(l)[1], ['2024-01-10', 1]); assert.deepEqual(F.weekly(l, true), [['2025-01-01', 52], ['2025-01-08', 52]]); assert.equal(F.weekly({ ...l, last: '2025-01-06' }).pop()[0], '2025-01-06');
  assert.deepEqual(F.monthly(['2024-11', [1, null, 3]]), [['2024-11-28', 1], ['2025-01-28', 3]]); assert.deepEqual(F.monthly(['2024-01', [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 20]], true), [['2025-01-28', 19]]);
});
const D = { repo: { now: 20.5, day: { d: '2026-12-31', bn: 20.5 } }, window: { bn: 13.065, d: '2026-12-30', w1: 2.8, most_since: '2023-04-12' }, swaps: { now: 0.3465, d: '2026-12-30' }, rescue: { bn: 0.007, d: '2026-12-30' } };
test('what the Fed has lent out, largest first', () => {
  const o = F.owed(D); assert.deepEqual(o.rows.map((r) => r.k), ['repo', 'window', 'swaps', 'rescue']); assert.ok(Math.abs(o.sum - 33.9185) < 1e-9);
  assert.equal(F.lendSaid(D), 'The Fed has $33.9 billion lent out now: $20.5 billion in repo and $13.1 billion at the discount window.');
  assert.match(F.windowSaid(D.window), /^Banks owed \$13\.1 billion on Wednesday, Dec 30, \$2\.8 billion more than the week before, and the most since April 2023\.$/);
  assert.equal(F.behind({ T: 20, M: 0.5 }), 'Against $20 billion of Treasuries and $500 million of mortgage bonds'); assert.equal(F.nights('2026-12-31', '2027-01-04'), 4);
});
test('a wave of one month is named once', () => { assert.equal(F.wave({ from: '2005-08-03', to: '2005-08-17', d: '2005-08-03', weeks: 2 }), 'August 2005'); assert.equal(F.wave({ from: '2022-02-16', to: '2023-05-10', weeks: 44 }), 'February 2022 to May 2023'); });
test('a spike is said as one, a calm day as calm', () => {
  const r = { rate: 4.2, d: '2026-12-30', over: 3, spike: false, year: [['2026-12-01', 4.02, 12.5, 'start of the month']] };
  assert.equal(F.repoSaid(r), 'Overnight cash cost 4.20% on Wednesday, Dec 30. That is no spike: the last one was on Dec 1, at 4.02%.');
  assert.match(F.repoSaid({ ...r, spike: true, over: 30 }), /^Spike\. .*0\.30 points more/);
});
test('buying: the last day, the next, and only spans with something in them', () => {
  const b = { last: { d: '2026-12-21', bought: 4.199, ops: [{ k: 'bill' }] }, plan: { rows: [['2026-12-21', 4.2, 'done', 'x'], ['2027-01-05', 2.8, 'next', 'Bill 4 to 12 months']] }, totals: [{ id: 'month', n: 'This month', ops: 0, bought: 0 }, { id: 'ytd', n: 'This year', ops: 0, bought: 0 }, { id: 'y1', n: 'Last 12 months', ops: 72, bought: 372.3, from: '2026-01-02' }, { id: 'all', n: 'x', ops: 1847, bought: 6737, from: '2005-08-25' }] };
  assert.equal(F.buySaid(b), 'The Fed last bought on Monday, Dec 21: $4.2 billion of bills. The next is on Tuesday, Jan 5, up to $2.8 billion.');
  assert.deepEqual(F.spans(b).map((x) => x.n), ['Last 12 months', 'Since August 2005']); assert.equal(F.sector('Bill 4 to 12 months'), 'Bills due in 4 to 12 months');
});
