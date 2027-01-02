import test from 'node:test';
import assert from 'node:assert/strict';
import * as Y from '../ui/src/lib/yields.js';

const D = (x = {}) => ({ rows: [{ k: '2Y', v: 4.98, ch: [15, 13, 24] }, { k: '10Y', v: 5.21, ch: [15, 17, 28] }], gaps: [{ k: '10Y2Y', v: 0.23, ch: [0, 4, 4] }], real: [], hope: [], ...x });
test('the first lines say what the 10-year pays and how the curve stands', () => {
  assert.equal(Y.said(D()), 'The 10-year pays 5.21%, 0.28 more than a month ago. That is 0.23 more than the 2-year, so the curve slopes up as it usually does.');
  assert.match(Y.said(D({ gaps: [{ k: '10Y2Y', v: -0.4, ch: [0, 0, 0] }] })), /upside down: that is 0\.40 less than the 2-year/);
  assert.match(Y.said(D({ rows: [{ k: '10Y', v: 5.21, ch: [0, 0, 0] }] })), /the same as a month ago/); assert.equal(Y.said({ rows: [] }), '');
});
test('yields carry a percent sign, gaps a sign of their own', () => {
  assert.equal(Y.rate(5), '5.00%'); assert.equal(Y.rate(null), '–'); assert.equal(Y.gap(-0.4), '−0.40'); assert.equal(Y.gap(0.23), '+0.23');
  assert.equal(Y.standing({ rank: 84, from: '1996' }), 'Higher than on 84 of 100 days since 1996'); assert.equal(Y.standing({ rank: 100, from: '2003' }), 'Among the highest since 2003');
});
test('months since 1996 and the change on the same month a year before', () => {
  const l = ['1996-11', [5, null, 5.5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 6, 7]];
  assert.deepEqual(Y.monthly(l)[0], ['1996-11-28', 5]); assert.equal(Y.monthly(l)[1][0], '1997-01-28');
  assert.deepEqual(Y.monthly(l, true), [['1997-11-28', 1]]); assert.deepEqual(Y.monthly(null), []);
});
test('quarters of auctions, each against the same quarter a year before', () => {
  const q = [['2000-Q1', 1.5, null, 6.5], ['2000-Q2', 2, null, 6.4], ['2001-Q1', 2.5, 40, 5]];
  assert.deepEqual(Y.quarters(q, 'btc'), [['2000-02-15', 1.5], ['2000-05-15', 2], ['2001-02-15', 2.5]]); assert.deepEqual(Y.quarters(q, 'btc', true), [['2001-02-15', 1]]);
  assert.deepEqual(Y.quarters(q, 'pd'), [['2001-02-15', 40]]); assert.deepEqual(Y.quarters(q, 'pd', true), []);
  assert.equal(Y.QSAY.btc(2.614), '2.61 bids per dollar'); assert.equal(Y.QYEAR.pd(-3.4), '−3 points on a year');
});
