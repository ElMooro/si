import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import * as A from '../ui/src/lib/alarm.js';
const core = createRequire(import.meta.url)('../../jh-crisis-alarm.js'), NOW = Date.parse('2027-01-02T15:00:00Z'), gate = (s) => ({ market: { spx: { s, since: '2026-10-16' } } });
const doc = (level, x) => ({ generated_at: '2027-01-02T13:25:00Z', level, since: '2026-03-30', cash: 'Cash means Treasury bills.', readings: [{ id: 'dollar', state: 'rising', bad: true, ok: true }, { id: 'ccc', state: 'falling', ok: true }, { id: 'repo', state: 'calm', ok: true }], ...x });
test('each level says what to do, its day and every reading; only level 3 is red', () => {
  const at = [0, 1, 2, 3].map((l) => A.read(core, doc(l), gate('r'), NOW));
  assert.deepEqual(at.map((x) => [x.name, x.act, x.red]), [['Crisis alarm: calm', '', false], ['Warning', 'No stock or ETF buys', false], ['Major warning', 'No stock or ETF buys', false], ['RED CRISIS', 'Go all in cash now', true]]);
  assert.equal(at[2].since, 'since Mar 30, 2026'); assert.deepEqual(at[2].inputs.map((i) => `${i.n} ${i.s} ${i.bad}`), ['S&P 500 rising false', 'Dollar rising true', 'CCC not rising false', 'SOFR calm false']); assert.equal(at[3].cash, 'Cash means Treasury bills.'); assert.equal(at[2].cash, '');
  assert.match(A.read(core, doc(0), gate('f'), NOW).act, /closed by the S&P 500/);
});
test('no reading or an old one is never red and keeps buys closed', () => { for (const d of [null, doc(3, { generated_at: '2026-12-30T13:25:00Z' }), doc(null)]) { const x = A.read(core, d, null, NOW); assert.equal(x.red, false); assert.equal(x.level, null); assert.match(x.act, /stay closed/); } });
test('it stands on stocks and funds, not on coins, futures, currencies and indexes', () => { assert.deepEqual(['AAPL', 'BRK-B', 'SPY', '^GSPC', 'GC=F', 'EURUSD=X', 'BTC-USD', 'DX-Y.NYB'].map(A.covers), [true, true, true, false, false, false, false, false]); });
