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
