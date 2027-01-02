'use strict';
// The app's "This fund" holdings block and "This stock" ETFs block read the ETF holdings engine's pages.
const test = require('node:test');
const assert = require('node:assert');
const { fundHoldingsRead, stockFundsRead, build } = require('../src/main/stockread.js');

const fund = {
  t: 'ARKK', as_of: '2026-12-15', source: 'ARK', n_lines: 4, top10_pct: 90, effective_lines: 3.2,
  holdings: { columns: ['ticker', 'name', 'weight_pct', 'shares', 'value_usd', 'what_the_line_is', 'sector'],
    rows: [['', 'US dollar', 5, 1, 1, 'Cash', ''], ['TSLA', 'Tesla', 40, 1, 1, 'US stocks', 'Consumer'], ['COIN', 'Coinbase', 30, 1, 1, 'US stocks', 'Financials'], ['ROKU', 'Roku', 25, 1, 1, 'US stocks', 'Communication']] },
  mix: [['Consumer', 42.1], ['Financials', 31.6], ['Communication', 26.3]],
  tilt: [['Technology', 0, 33, -33], ['Consumer', 42.1, 10, 32.1], ['Financials', 31.6, 13, 18.6], ['Utilities', 0.2, 2, -1.8]],
  changes: { last: { since: '2026-12-12', bought_usd: 9e6, sold_usd: -4e6, columns: ['ticker', 'name', 'shares_now', 'shares_before', 'shares_change', 'decision_shares', 'decision_usd', 'weight_now', 'weight_before', 'kind'],
    lines: [['TSLA', 'Tesla', 1, 1, 0, 0, 6e6, 40, 39, 'added'], ['COIN', 'Coinbase', 1, 1, 0, 0, -4e6, 30, 31, 'cut'], ['ROKU', 'Roku', 1, 0, 1, 1, 3e6, 25, 0, 'new']] } },
  overlap: [['SPY', 'SPDR S&P 500', 3.1, null, 6e11], ['QQQ', 'Invesco QQQ', 5.2, 2, 3e11]],
};
const stock = {
  t: 'NVDA', funds: 812, val: 9.1e11, out: 21.5, net: 5e8, net_m1: 2e9, a_funds: 140, a_net_m1: 3e8, a_added_m1: 60, a_cut_m1: 41,
  columns: ['fund', 'name', 'issuer', 'active', 'weight_pct', 'shares', 'value_usd', 'last_kind', 'last_decision_usd', 'month_decision_usd', 'fund_as_of'],
  rows: [['QQQ', 'Invesco QQQ', 'Invesco', 0, 8, 1, 3e10, 'held', 0, 0, '2026-12-15'], ['VOO', 'Vanguard S&P 500', 'Vanguard', 0, 7, 1, 9e10, 'held', 0, 0, '2026-11-30'],
    ['SPY', 'SPDR S&P 500', 'State Street', 0, 7, 1, 5e10, 'held', 0, 0, '2026-12-15'], ['ARKK', 'ARK Innovation', 'ARK', 1, 2, 1, 1e8, 'added', 1e7, 4e7, '2026-12-15'],
    ['FBCG', 'Fidelity Blue Chip', 'Fidelity', 1, 12, 1, 2e9, 'cut', -5e7, -9e7, '2026-12-15']],
};

test('a fund shows its lines without cash, its sectors against the S&P 500, what it added and cut, and its overlap', () => {
  const H = fundHoldingsRead(fund, 'ARKK');
  assert.deepStrictEqual(H.top.map(x => x.t), ['TSLA', 'COIN', 'ROKU']);
  assert.strictEqual(H.lines, 4);
  assert.deepStrictEqual(H.mix.map(x => x.name), ['Consumer', 'Financials']);   // sectors it holds, largest first; ones under half a percent left out
  assert.strictEqual(H.mix[0].spx, 10);
  assert.strictEqual(H.changes.since, '2026-12-12');
  assert.deepStrictEqual(H.changes.adds.map(x => x.t), ['TSLA', 'ROKU']);
  assert.deepStrictEqual(H.changes.cuts.map(x => x.t), ['COIN']);
  assert.deepStrictEqual(H.overlap.map(x => x.t), ['SPY', 'QQQ']);
});

test('a stock shows the S&P 500 funds first, then the largest holders, and what active funds did', () => {
  const E = stockFundsRead(stock, 'NVDA');
  assert.deepStrictEqual(E.holders.map(x => x.t), ['SPY', 'VOO', 'QQQ', 'FBCG', 'ARKK']);
  assert.deepStrictEqual(E.activeBuys.map(x => x.t), ['ARKK']);
  assert.deepStrictEqual(E.activeSells.map(x => x.t), ['FBCG']);
  assert.strictEqual(E.funds, 812);
  assert.strictEqual(E.aNetM1, 3e8);
});

test('another symbol\'s page, or none, gives no reading, and nothing is made up', () => {
  assert.strictEqual(fundHoldingsRead(fund, 'QQQ'), null);
  assert.strictEqual(fundHoldingsRead(null, 'ARKK'), null);
  assert.strictEqual(stockFundsRead(stock, 'AAPL'), null);
  assert.strictEqual(stockFundsRead({ t: 'NVDA' }, 'NVDA'), null);
  const F = build('ARKK', 'fund', { holdings: fund, etfs: stock });
  assert.ok(F.holdings && F.etfs === null);
  const S = build('NVDA', 'stock', { holdings: fund, etfs: stock });
  assert.ok(S.etfs && S.holdings === null);
});
