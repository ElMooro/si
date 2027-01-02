import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import * as R from '../ui/src/lib/rule.js';
import * as C from '../ui/src/lib/calls.js';
const core = createRequire(import.meta.url)('../../jh-copp-gate.js'), NOW = Date.parse('2027-01-02T15:00:00Z'), s = (x, d) => ({ s: x, since: d });
const head = (spx, dxy) => ({ good_until: '2027-01-10T23:59:00Z', market: { spx: s(spx, '2026-10-16'), dxy: s(dxy, '2026-03-27') }, sectors: [{ t: 'XLE', name: 'Energy', ...s('r', '2026-01-16') }] });
const part = { rows: { XOM: ['s', 'XLE', 'r', '2026-02-06', 1, 0], BIL: ['c', null, null, null], GLD: ['o', null, 'f', '2026-05-08', 1, 2] } };
test('a stock shows the four readings with their days, and is a buy only when all four agree', () => {
  const x = R.card(core, head('f', 'r'), part, 'XOM', NOW); assert.equal(x.big, 'Watch, no buy now');
  assert.deepEqual(x.rows.map((r) => [r.n, r.s, r.since, r.ok]), [['S&P 500', 'Falling', 'since Oct 16, 2026', false], ['Its sector, energy', 'Rising', 'since Jan 16, 2026', true], ['XOM itself', 'Rising', 'since Feb 6, 2026', true], ['The dollar', 'Rising', 'since Mar 27, 2026', false]]);
  assert.equal(R.card(core, head('r', 'f'), part, 'XOM', NOW).open, true); assert.equal(R.card(core, head('r', 'r'), part, 'XOM', NOW).open, false);
});
test('a gold fund follows itself and the dollar, cash and coins have no card, an old reading is shut, nothing is said before the files are in', () => {
  assert.deepEqual(R.card(core, head('f', 'f'), part, 'GLD', NOW).rows.map((r) => r.n), ['GLD itself', 'The dollar']); assert.equal(R.card(core, head('f', 'r'), part, 'BIL', NOW), null); assert.equal(R.card(core, head('f', 'r'), part, 'BTC-USD', NOW), null);
  assert.equal(R.card(core, { ...head('r', 'f'), good_until: '2026-12-20T00:00:00Z' }, part, 'XOM', NOW).stale, true); assert.equal(R.card(core, null, part, 'XOM', NOW), null); assert.equal(R.shard('xom'), 'data/copp-gate/n/X.json');
});
test('best trades never reads buy while the rule is shut', () => {
  const d = (copp) => ({ market: { action: 'buy' }, picks: [{ t: 'XOM' }], copp });
  assert.deepEqual([C.trades(d({ open: false })).big, C.trades(d({ open: false })).say], ['Wait', 'To watch: XOM']); assert.equal(C.trades(d({ open: true })).big, 'Buy');
});
