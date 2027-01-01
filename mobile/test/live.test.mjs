import test from 'node:test';
import assert from 'node:assert/strict';
import * as L from '../ui/src/lib/live.js';
import { PLACES, findPlace } from '../ui/src/lib/places.js';

const doc = { session: '2027-01-04', live: true, at: '2027-01-04T18:35:00Z', stocks: { NVDA: 2, AAPL: -1 }, funds: { SPY: 0.5, XLK: 1.2, TLT: -0.3 }, more: { GCUSD: 0.9, 'BTC-USD': -2 }, up: [['ABC', 'Alpha', 12.5, 340, 3.2, 41]], down: [] };
const W = ['1D', '1W'];
test('a map takes the running session, its other spans stay', () => {
  const m = { id: 'stocks', win: W, d: '2026-12-31', t: [['NVDA', 'NVIDIA', 'Technology', 9, -5, 7], ['AAPL', 'Apple', 'Technology', 8, 1, 2], ['OLD', 'Old', 'x', 1, 3, 4]] }, f = L.fresh(m, doc);
  assert.deepEqual(f.t.map((r) => r[4]), [2, -1, null]); assert.equal(f.t[0][5], 7); assert.equal(f.now.live, true); assert.equal(m.t[0][4], -5);
  assert.equal(L.fresh(m, { ...doc, session: '2026-12-31' }), m); assert.equal(L.fresh(m, null), m); assert.equal(L.fresh({ ...m, id: 'world' }, doc).now, undefined);
  assert.equal(L.fresh({ ...m, t: [m.t[2], m.t[2], m.t[0]] }, doc).now, undefined);           // too few prices: the last close stays
});
test('funds, metals, coins, the index and what the phone knows itself', () => {
  const m = { id: 'assets', win: W, d: '2026-12-31', first: ['^GSPC', 'S&P 500', '', null, 0, 0], t: [['TLT', 'a', 'b', null, 1, 1], ['GC=F', 'a', 'b', null, 1, 1], ['BTC-USD', 'a', 'b', null, 1, 1], ['EURUSD=X', 'a', 'b', null, 1, 1]] };
  assert.deepEqual(L.fresh(m, doc, { 'EURUSD=X': 0.2, '^GSPC': 0.61 }).t.map((r) => r[4]), [-0.3, 0.9, -2, 0.2]);
  assert.equal(L.fresh(m, doc, { '^GSPC': 0.61 }).first[4], 0.61); assert.equal(L.fresh(m, doc).first[4], 0.5);
});
test('the words', () => {
  assert.equal(L.when(doc), 'At 12:35 PM, prices about 15 minutes old'); assert.equal(L.when({ session: '2026-12-31', live: false }), 'Close of Thursday, Dec 31');
  assert.equal(L.title(doc), 'Moving most today'); assert.equal(L.title({ session: '2026-12-31' }), 'Moved most on Thursday');
  assert.equal(L.traded({ usd: 1240, times: 3.2 }), '$1.2B, 3.2× usual'); assert.equal(L.traded({ usd: 88, times: null }), '$88M'); assert.equal(L.traded({ usd: null, times: null }), '');
  assert.deepEqual(L.list(doc, 'up')[0], { sym: 'ABC', name: 'Alpha', ch: 12.5, usd: 340, times: 3.2, px: 41 });
  assert.deepEqual(L.renew([['NVDA', 'n', 0, 0], ['ZZ', 'n', 0, 0]], 3, doc, '2026-12-31', 'stocks').map((r) => r[3]), [2, null]); assert.equal(L.renew([], 3, doc, '2027-01-04', 'stocks'), null);
});
test('every screen is found by its name and by what is on it', () => {
  const n = (q) => findPlace(q).map((p) => p.n);
  assert.equal(n('repo')[0], 'Repo and SOFR'); assert.equal(n('compare')[0], 'Compare graphs'); assert.ok(n('dividends').includes('Week ahead')); assert.equal(n('discount window')[0], 'Fed lending'); assert.deepEqual(n('q'), []); assert.deepEqual(n('zzzz'), []);
  assert.equal(new Set(PLACES.map((p) => p.n)).size, PLACES.length); for (const p of PLACES) assert.ok(p.page || p.tab || p.own, p.n);
});
