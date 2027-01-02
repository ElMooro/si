const test = require('node:test');
const assert = require('node:assert');
const { DayMovers, universe, rank } = require('../src/main/daymovers');

test('universe: the largest stocks only, no funds or odd symbols', () => {
  const u = universe([['NVDA', 'NVIDIA', 's'], ['SPY', 'SPDR', 'f'], ['BRK-B', 'Berkshire', 's'], ['^VIX', 'x', 's'], ['AAPL', 'Apple', 's']], 2);
  assert.deepStrictEqual(u.map(x => x.t), ['NVDA', 'BRK-B']);
});

test('rank: top gainers and losers from the previous close, broken closes left out', () => {
  const r = rank({ A: { price: 110, prevClose: 100 }, B: { price: 95, prevClose: 100 }, C: { price: 101, changePct: 1 }, D: { price: 5, prevClose: 1 }, E: { price: 0 } }, { A: 'Alpha' }, 2);
  assert.deepStrictEqual(r.up.map(x => [x.t, x.chgPct, x.n]), [['A', 10, 'Alpha'], ['C', 1, '']]);
  assert.deepStrictEqual(r.dn.map(x => [x.t, x.chgPct]), [['B', -5]]);
  assert.strictEqual(r.n, 3);
});

test('DayMovers reads the universe in batches of 50 and reports once per change', async () => {
  const list = Array.from({ length: 120 }, (_, i) => ['T' + String.fromCharCode(65 + (i % 26)) + String.fromCharCode(65 + Math.floor(i / 26)), 'n', 's']);
  const urls = []; let n = 0;
  const dm = new DayMovers({ proxy: 'P', symbols: () => list, onChange: () => n++, now: () => 0,
    fetchJson: async (u) => { urls.push(u); const ids = decodeURIComponent(u.split('tickers=')[1]).split(','); const t = {}; ids.forEach((id, k) => { t[id] = { price: 100 + k, prevClose: 100 }; }); return { tickers: t }; } });
  const s = await dm.refresh();
  assert.strictEqual(urls.length, 3);
  assert.strictEqual(s.of, 120);
  assert.strictEqual(s.up.length, 5);
  await dm.refresh();
  assert.strictEqual(n, 1);
});

test('DayMovers takes the last two daily closes when the live source answers with no prices, and says so', async () => {
  const list = Array.from({ length: 30 }, (_, i) => ['S' + String.fromCharCode(65 + i % 26) + (i >= 26 ? 'Z' : ''), 'n', 's']);
  let t = 0, bars = 0;
  const dm = new DayMovers({ proxy: 'P', symbols: () => list, now: () => t,
    fetchJson: async (u) => { if (u.includes('/quotes')) return { tickers: {} }; bars++; const k = list.findIndex(e => u.includes('symbol=' + e[0] + '&')); return { bars: [{ close: 100 }, { close: 100 + (k - 15) / 2 }] }; } });
  const s = await dm.refresh();
  assert.strictEqual(s.from, 'daily');
  assert.strictEqual(s.up.length, 5);
  assert.strictEqual(s.dn.length, 5);
  assert.strictEqual(bars, 30);
  t = 60 * 1000; await dm.refresh();
  assert.strictEqual(bars, 30);   // not read again within 15 minutes
});
