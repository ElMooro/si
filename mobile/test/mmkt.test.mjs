import test from 'node:test';
import assert from 'node:assert/strict';
import * as M from '../ui/src/lib/mmkt.js';

test('rates in percent, gaps in points, amounts in dollars, each change in its own way', () => {
  assert.deepEqual([M.show(4.2, '%'), M.show(7.5, 'bp'), M.show(null, '%')], ['4.20%', '0.07 points', '–']); assert.match(M.show(8549.9, '$bn'), /^\$8\.55 T/);
  assert.equal(M.change(0.49, { id: 'repo', u: '%' }), '+0.49 points'); assert.equal(M.change(6.1, { id: 'mmf', u: '$bn' }), '+6.1%'); assert.match(M.change(-83.7, { id: 'rrp', u: '$bn' }), /^−\$8[34]/); assert.equal(M.change(0, { id: 'ff', u: '%' }), 'no change');
  assert.equal(M.sub({ id: 'ff', u: '%', d: '2026-12-30', y1: 0.5 }, '2026-12-31'), 'Dec 30, +0.50 on a year');
  assert.deepEqual(M.terms({ x: [28, 42, 91], now: [4.18, null, 4.32], y1: [3.59, 1, null] }), [{ x: 28, n: '4 weeks', v: 4.18, y: 0.59 }, { x: 91, n: '3 months', v: 4.32, y: null }]);
});
test('signs: lit first, ended ones out, and what each did in the four crises', () => {
  const d = { signs: [{ k: 'a', l: 0 }, { k: 'b', l: 2, crises: { 1998: 'none', 2008: 'before', 2019: 'silent', 2020: 'after' } }, { k: 't', l: 0, ended: true }] };
  assert.deepEqual(M.signs(d).map((s) => s.k), ['b', 'a']); assert.equal(M.record(d.signs[1]), 'Warned before 1 of 3 crises'); assert.equal(M.record(d.signs[0]), ''); assert.equal(M.worst({ months: { m: ['2007-08', '2007-09'], lit: [8, 11], n: [13, 13] } }), 'The most ever was 11 of 13, in September 2007.');
});
test('the range of the Fed and the newest spikes', () => {
  const b = M.band({ top: 4.25, bot: 4, iorb: 4.15, rrpr: 4, repo: 4.2, dear: 4.29, ff: 4.14 }); assert.deepEqual(b.dots.filter((x) => x.over).map((x) => x.k), ['dear']); assert.ok(b.from > 5 && b.to < 95 && b.dots.every((x) => x.at > 0 && x.at < 100));
  assert.equal(M.spikes({ as_of: '2026-12-31', spikes: [{ n: 'x', u: 'bp', d: '2026-11-30', v: 15.5, usual: 2, turn: 'month end' }] })[0].sub, 'Nov 30, month end, usual 0.02 points');
});
test('a daily line: weeks when it is long, the change on a year only against a day close by', () => {
  const t = [10957, ...Array(1499).fill(1)], h = { id: 'b13', u: '%', t, v: t.map((_, i) => i / 100) }, a = M.long(h), y = M.long(h, { year: true });
  assert.ok(a.length < 230 && a.length > 200); assert.equal(a[a.length - 1][1], 14.99); assert.ok(y.every((p) => Math.abs(p[1] - 3.65) < 0.02)); assert.equal(M.long(h, { from: '2004-01-01' })[0][0] >= '2004-01-01', true);
  assert.equal(M.long({ id: 'cpout', u: '$bn', t: [10957, 365], v: [100, 110] }, { year: true })[0][1], 10); assert.equal(M.long({ id: 'rrp', u: '$bn', t: [10957, 365], v: [100, 110] }, { year: true })[0][1], 10); assert.deepEqual(M.long({ id: 'x', u: '%', t: [10957, 700], v: [1, 2] }, { year: true }), []);
  assert.equal(M.since('5Y', '2026-12-31'), '2021-12-31'); assert.equal(M.since('Since 1996', '2026-12-31'), '1996-01-01');
});
