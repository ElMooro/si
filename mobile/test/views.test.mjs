import test from 'node:test';
import assert from 'node:assert/strict';
import * as V from '../ui/src/lib/views.js';
import { corpDays } from '../ui/src/lib/corp.js';

const index = { tools: { pick: { verdict: 'weak', href: '/a', title: 'A' }, sell: { verdict: 'edge', href: '/b' }, hide: { verdict: null } } };
const v = { pick: { rank: 464, of: 501, traps: ['altman', 'dd'], lean: -1 }, sell: { v: 'Watch', fire: ['Two closes under', 'Month end under', 'Trails', 'More'], lean: 0 }, hide: { score: 237, lean: null }, comps: { industry: 'Chips', n: 38, m: [['P/E', 14.48, 40.99, 16], ['ROE %', 106.67, 8.72, 99], ['Dividend yield %', 1, 2, 3], ['Debt/equity', 0.15, 0.44, 18]] }, _sum: { views: 3, up_all: 0, down_all: 1, proven: 0 } };
test('each engine in a plain sentence, what passed its test first', () => {
  const l = V.rows(index, v);
  assert.deepEqual(l.map((x) => x.k), ['sell', 'pick', 'hide']); assert.equal(l[1].text, 'Ranked 464 of 501 in the S&P 500. Warnings: a weak balance sheet, a thin cushion against default'); assert.equal(l[0].text, 'Watch. 4 of its rules fired: Two closes under, month end under, trails'); assert.equal(l[2].text, 'Fell 2.4 times as hard as the S&P 500');
  assert.deepEqual(l[0].test, ['Passed its test', 'up']); assert.equal(l[2].test, null); assert.deepEqual(V.rows(index, null), []);
  assert.equal(V.say('hide', { score: 40 }), 'Fell 60% less than the S&P 500'); assert.equal(V.say('finder', { p_target: 7.1 }), 'Fits one of its setups, reaches its target 7 times in 100'); assert.equal(V.say('drift', { sue: 5 }), 'Earnings came in far above forecasts');
  for (const k of ['pick', 'score', 'drift', 'sell', 'boom', 'finder', 'explosive', 'hide', 'style', 'rr', 'etf']) assert.ok(!/NaN|undefined|null/.test(V.say(k, k === 'boom' ? { industry: 'x', place: 1, of: 2 } : k === 'pick' ? { rank: 1, of: 2 } : {})), k);
});
test('the sum says how much it is worth', () => {
  assert.equal(V.sum(v), '0 of its engines lean up and 1 lean down. None of them passed its own test, so read these as views, not forecasts.');
  assert.match(V.sum({ _sum: { views: 3, up_all: 2, down_all: 1, proven: 1, up: 1, down: 0 } }), /1 of them passed its own test: 1 up, 0 down/); assert.equal(V.sum({}), '');
});
test('against its industry: cheap and profitable are good, debt is not', () => {
  assert.deepEqual(V.peers(v.comps).map((m) => [m.name, m.v, m.side]), [['Price to earnings', '14.5×', 1], ['Return on equity', '106.7%', 1], ['Debt to equity', '0.15×', 1]]);
});
test('addresses', () => { assert.equal(V.shard('NVDA'), 'data/ticker-views/N.json'); assert.equal(V.shard('^X'), 'data/ticker-views/_.json'); assert.equal(V.together(['^GSPC', 'NVDA']), '/compare-graphs.html#r=1y&g=px%3A%5EGSPC&g=px%3ANVDA'); assert.equal(V.together(['^GSPC', 'FRED:UNRATE'], 'max', true), '/compare-graphs.html#y=own&r=max&g=px%3A%5EGSPC&g=sr%3AFRED%3AUNRATE'); });

test('dividends, splits and new listings by day', () => {
  const doc = { dividends: [{ date: '2027-01-04', rows: [{ t: 'A', name: 'Small Inc.', mcap: 1e9, sp: false, amt: 0.5 }, { t: 'B', name: 'Big Inc. Common Stock', mcap: 2e10, sp: false, amt: 0.635, yield: 4.6, pay: '2027-02-01' }, { t: 'C', name: 'C', mcap: 3e10, sp: true, amt: 0.05, special: true }] }], splits: [{ date: '2027-01-05', rows: [{ t: 'S', name: 'S', ratio: '1-for-40', reverse: true, mcap: null }] }], ipos: [] }, d = corpDays(doc, 'div').get('2027-01-04');
  assert.deepEqual(d.map((x) => [x.t, x.name, x.right, x.small]), [['C', 'C', '$0.050', 'a one-off'], ['B', 'Big Inc.', '$0.64', '4.6% a year']]);
  assert.deepEqual(corpDays(doc, 'split').get('2027-01-05')[0].right, '1 for 40'); assert.equal(corpDays(doc, 'ipo').size, 0); assert.equal(corpDays(null, 'div').size, 0);
});
