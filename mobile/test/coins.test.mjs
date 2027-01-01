import test from 'node:test';
import assert from 'node:assert/strict';
import * as C from '../ui/src/lib/coins.js';

test('an engine\'s sentence reads plainly', () => {
  assert.equal(C.plain('54% of coins are in profit; recent buyers are -0%'), '54% of coins are in profit; recent buyers are 0%');
  assert.equal(C.plain('Bitcoin funds: -$1.5B in a month, -$7.3B in a year'), 'Bitcoin funds: −$1.5B in a month, −$7.3B in a year');
  assert.equal(C.plain('1,427,060 Bitcoin on exchanges, +15282 in a month'), '1,427,060 Bitcoin on exchanges, +15,282 in a month');
  assert.equal(C.plain('$279B in stablecoins, -0.3% in 30 days'), '$279B in stablecoins, −0.3% in 30 days'); assert.equal(C.plain('over 30 days 60 beat it.'), 'over 30 days 60 beat it');
});
test('mood, flows and spans', () => {
  assert.deepEqual([19, 40, 50, 60, 80, null].map(C.mood), ['Extreme fear', 'Fear', 'Neither', 'Greed', 'Extreme greed', '']); assert.equal(C.pc(0.0099).toFixed(2), '0.99'); assert.equal(C.pc(null), null);
  const f = C.flows({ btc_etf: { flow_today_usd: 53200000, cum_5d_usd: 489800000, cum_30d_usd: -5375200000, cum_since_launch_usd: 49333800000, last_date: '2026-12-30' } }); assert.equal(f.length, 1); assert.equal(f[0].m, -5375.2); assert.equal(f[0].d, 53.2);
  assert.deepEqual(C.groups({ tools: [{ g: 'A' }, { g: 'B' }, { g: 'A' }] }), ['A', 'B']);
});
