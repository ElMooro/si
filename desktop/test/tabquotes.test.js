const test = require('node:test');
const assert = require('node:assert');
const { TabQuotes, fromQuotes, fromBars } = require('../src/main/tabquotes');

test('fromQuotes and fromBars read the day change', () => {
  assert.deepStrictEqual(fromQuotes({ tickers: { NVDA: { price: 180, changePct: -1.234 }, XLK: { price: 156.07, prevClose: 154.2 }, BAD: { price: 0 } } }),
    { NVDA: { px: 180, chgPct: -1.23 }, XLK: { px: 156.07, chgPct: 1.21 } });
  assert.deepStrictEqual(fromBars({ bars: [{ close: 100 }, { close: 102 }] }), { px: 102, chgPct: 2 });
  assert.strictEqual(fromBars({ bars: [] }), null);
});

test('TabQuotes: one quotes request for stocks, Yahoo bars for an index, change reported once', async () => {
  const urls = [];
  let changes = 0;
  const tq = new TabQuotes({
    proxy: 'P', symbols: () => ['NVDA', 'XLK', '^VIX', 'NVDA', 'FRED:UNRATE'], onChange: () => changes++, now: () => 1e12,
    fetchJson: async (u) => { urls.push(u); return u.includes('/quotes') ? { tickers: { NVDA: { price: 180, changePct: 2 }, XLK: { price: 150, changePct: -1 } } } : { bars: [{ close: 20 }, { close: 22 }] }; },
  });
  assert.strictEqual(await tq.check(), true);
  assert.strictEqual(urls.filter(u => u.includes('/quotes')).length, 1);
  assert.strictEqual(urls.filter(u => u.includes('yf-ohlc')).length, 1);
  assert.deepStrictEqual([tq.get('nvda').chgPct, tq.get('XLK').chgPct, tq.get('^VIX').chgPct], [2, -1, 10]);
  assert.strictEqual(tq.get('FRED:UNRATE'), null);
  assert.strictEqual(await tq.check(), false, 'same prices: no change sent');
  assert.strictEqual(urls.filter(u => u.includes('yf-ohlc')).length, 1, 'Yahoo read at most every 5 minutes');
  assert.strictEqual(changes, 1);
});

test('fromSeries: percent series give a change in points, others in %, with the reading date', () => {
  const { fromSeries } = require('../src/main/tabquotes');
  assert.deepStrictEqual(fromSeries({ unit: 'Percent', obs: [['2026-12-24', 4.9], ['2026-12-26', 4.95]] }), { px: 4.95, asOf: '2026-12-26', basis: 'obs', chgPts: 0.05 });
  assert.deepStrictEqual(fromSeries({ unit: 'Thousands of Persons', obs: [['2026-10-01', 200], ['2026-11-01', 202], ['2026-12-01', null]] }), { px: 202, asOf: '2026-11-01', basis: 'obs', chgPct: 1 });
  assert.strictEqual(fromSeries({ obs: [] }), null);
});

test('TabQuotes: a FRED tab and a coin the live route misses twice both get a change from /series', async () => {
  let t = 1e12;
  const urls = [];
  const tq = new TabQuotes({
    proxy: 'P', symbols: () => ['FRED:DGS10', 'PEPE-USD'], onChange: () => {}, now: () => t,
    fetchJson: async (u) => {
      urls.push(u);
      if (u.includes('yf-ohlc')) return { bars: [] };
      if (u.includes('fred%3ADGS10')) return { unit: 'Percent', obs: [['2026-12-24', 4.9], ['2026-12-26', 4.95]] };
      if (u.includes('series?id=PEPE-USD')) return { unit: 'USD', obs: [['2026-12-27', 0.00001], ['2026-12-28', 0.000011]] };
      return null;
    },
  });
  await tq.check();
  assert.strictEqual(tq.get('FRED:DGS10').chgPts, 0.05);
  assert.ok(urls.some(u => u.includes('/series?id=fred%3ADGS10')));
  assert.strictEqual(tq.get('PEPE-USD').chgPct, 10, 'a coin Yahoo misses is read from /series in the same round');
  const n = urls.filter(u => u.includes('fred%3ADGS10')).length;
  t += 10 * 60 * 1000; await tq.check();
  assert.strictEqual(urls.filter(u => u.includes('fred%3ADGS10')).length, n, 'series read at most every 30 minutes');
});

test('TabQuotes: a series read that fails is tried again after 90 seconds, a good one after 30 minutes', async () => {
  let t = 1e12, fail = true, reads = 0;
  const tq = new TabQuotes({
    proxy: 'P', symbols: () => ['FRED:UNRATE'], onChange: () => {}, now: () => t,
    fetchJson: async (u) => { if (!u.includes('/series')) return null; reads++; if (fail) throw new Error('busy'); return { unit: 'Percent', obs: [['2026-10-01', 4.1], ['2026-11-01', 4.0]] }; },
  });
  await tq.check();
  assert.strictEqual(reads, 1);
  assert.strictEqual(tq.get('FRED:UNRATE'), null);
  t += 60 * 1000; await tq.check();
  assert.strictEqual(reads, 1, 'not again within 90 s');
  fail = false; t += 31 * 1000; await tq.check();
  assert.strictEqual(reads, 2, 'tried again after 90 s');
  assert.strictEqual(tq.get('FRED:UNRATE').chgPts, -0.1);
  t += 10 * 60 * 1000; await tq.check();
  assert.strictEqual(reads, 2, 'a good read waits 30 minutes');
});

test('a stock tab takes the free daily closes when the live quote source answers with no prices', async () => {
  const urls = [];
  const tq = new TabQuotes({ proxy: 'P', symbols: () => ['MSFT', 'BRK.B'], onChange: () => {}, now: () => 1e12,
    fetchJson: async (u) => { urls.push(u); return u.includes('/quotes') ? { tickers: {} } : { bars: [{ close: 100 }, { close: 101 }] }; } });
  await tq.check();
  assert.ok(urls.some(u => u.includes('yf-ohlc?symbol=MSFT&')));
  assert.ok(urls.some(u => u.includes('yf-ohlc?symbol=BRK-B&')));
  assert.strictEqual(tq.q.MSFT.px, 101);
});
