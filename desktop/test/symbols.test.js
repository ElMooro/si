'use strict';
const test = require('node:test');
const assert = require('node:assert');
const { buildSymbolIndex, SymbolIndex } = require('../src/main/symbols');
const { searchSymbols } = require('../src/shared/search');

// Shapes copied from data/smart-money-footprints/stocks.json and etfs.json ({columns, rows}).
const STOCKS = {
  as_of: '2026-12-10',
  columns: ['t', 'n', 'sec', 'ind', 'mcap', 'score', 'verdict'],
  rows: [
    ['NVDA', 'NVIDIA Corporation', 'Technology', 'Semiconductors', 4.3e12, -16.1, 'SELLING'],
    ['AAPL', 'Apple Inc.', 'Technology', 'Consumer Electronics', 4.96e12, -16.0, 'SELLING'],
    ['APLE', 'Apple Hospitality REIT, Inc.', 'Real Estate', 'REIT', 3.1e9, 4.2, 'MIXED'],
    ['BRK-B', 'Berkshire Hathaway Inc.', 'Financial Services', 'Insurance', 1.0e12, 12, 'MIXED'],
    ['bad ticker', 'Nope', '', '', 1, 0, ''],
  ],
};
const ETFS = {
  as_of: '2026-12-10',
  columns: ['t', 'n', 'cls', 'cat', 'focus', 'lev', 'bear', 'aum', 'score', 'verdict'],
  rows: [
    ['GDX', 'VanEck Gold Miners ETF', 'Equity', 'Precious Metals', null, null, null, 2.1e10, -40, 'SELLING'],
    ['NVDX', 'T-Rex 2X Long NVIDIA Daily Target ETF', 'Equity', 'Single Stock', null, 2, null, 6e8, null, ''],
    ['NVDQ', 'T-Rex 2X Inverse NVIDIA Daily Target ETF', 'Equity', 'Single Stock', null, -2, true, 4e7, null, ''],
    ['AAPL', 'duplicate ticker is ignored', 'Equity', '', null, null, null, 1, 0, ''],
  ],
};

test('symbol index: stocks and funds, biggest first, leverage named, bad and repeated tickers dropped', () => {
  const L = buildSymbolIndex(STOCKS, ETFS);
  assert.deepStrictEqual(L.map(e => e[0]), ['AAPL', 'NVDA', 'BRK-B', 'GDX', 'APLE', 'NVDX', 'NVDQ']);
  assert.deepStrictEqual(L[1], ['NVDA', 'NVIDIA Corporation', 's', 'Technology', 4.3e12, 'SELLING', -16]);
  assert.strictEqual(L.find(e => e[0] === 'NVDX')[3], 'Single Stock, 2x');
  assert.strictEqual(L.find(e => e[0] === 'NVDQ')[3], 'Single Stock, 2x inverse');
  assert.strictEqual(L.find(e => e[0] === 'GDX')[2], 'f');
  assert.deepStrictEqual(buildSymbolIndex(null, null), []);
});

test('search by name or ticker: the typed ticker first, whole-word names, bigger wins ties', () => {
  const L = buildSymbolIndex(STOCKS, ETFS);
  const s = (q) => searchSymbols(L, q, 5).map(e => e[0]);
  assert.deepStrictEqual(s('nvidia'), ['NVDA', 'NVDX', 'NVDQ']);
  assert.deepStrictEqual(s('NVDA'), ['NVDA']);
  assert.strictEqual(s('nvd')[0], 'NVDA');
  assert.deepStrictEqual(s('apple'), ['AAPL', 'APLE']);
  assert.deepStrictEqual(s('gold miners'), ['GDX']);
  assert.deepStrictEqual(s('brk.b'), ['BRK-B']);
  assert.deepStrictEqual(s('berkshire'), ['BRK-B']);
  assert.deepStrictEqual(s('zzzz'), []);
  assert.deepStrictEqual(s(''), []);
});

test('symbol index: sends the list once, then only says it is the same', async () => {
  const docs = { 'data/smart-money-footprints/stocks.json': STOCKS, 'data/smart-money-footprints/etfs.json': ETFS };
  const ix = new SymbolIndex({ fetchDoc: async (p) => docs[p] || null, now: () => 42 });
  await ix.refresh();
  assert.deepStrictEqual(ix.state(), { version: 42, asOf: '2026-12-10', count: 7 });
  assert.strictEqual(ix.payload(0).list.length, 7);
  assert.deepStrictEqual(ix.payload(42), { version: 42, same: true });
  const none = new SymbolIndex({ fetchDoc: async () => null });
  assert.deepStrictEqual(await none.refresh(), []);
});
