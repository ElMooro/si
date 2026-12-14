'use strict';
// Khalid, 2026-12-14 17:31 UTC: "Also in overview when i pull a crypto etf company you should analzye its marking cap versus its NAV when its
// market cap is underpriced in comparison to its crypto asset value it should flash in green and when its marketcap is overpriced in regards
// to its crypto net asset value it shoild flash red and add all the metrics to stocks, etfs, crypot that would help with their valuation .
// For ex comparing them to their peers in te industry is one bur you can add as many as necessary"
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const ROOT = path.join(__dirname, '..');
const SRC = fs.readFileSync(path.join(ROOT, 'jh-chart-dock-research.js'), 'utf8');
const LAMBDA = fs.readFileSync(path.join(ROOT, 'aws/lambdas/justhodl-crypto-treasuries/source/lambda_function.py'), 'utf8');
const MAN = JSON.parse(fs.readFileSync(path.join(ROOT, 'config/schedule-manifest.json'), 'utf8'));

function load() {
  const win = { document: {}, localStorage: { getItem: () => null, setItem() {} } };
  const ctx = vm.createContext({ window: win, setTimeout: () => 0, Math, Date, JSON, Object, Array, String, Number, isFinite, Promise, encodeURIComponent });
  vm.runInContext(SRC, ctx);
  return win.JHDockResearch;
}
const R = load();
const day = (iso) => Date.parse(iso + 'T21:00:00Z') / 1000;
const bars = [{ time: day('2026-12-10'), close: 60 }, { time: day('2026-12-11'), close: 61 }, { time: day('2026-12-14'), close: 62 }];
const TREAS = {
  version: '1.0.0', as_of: '2026-12-14T13:25:00Z', source: 'CoinGecko public treasury list', coins: { BTC: { price_usd: 50000 } },
  order: ['MSTR', 'XXI'], companies: {
    MSTR: { name: 'Strategy', holdings: { BTC: 800000 }, value_usd: 40e9, cost_usd: 60e9, supply_pct: { BTC: 4 } },
    XXI: { name: 'Twenty One', holdings: { BTC: 40000 }, value_usd: 2e9, cost_usd: null, supply_pct: {} } } };

test('mNAV: market cap over the coins held, green under, red over, par within 5%', () => {
  assert.equal(R.mnavOf({ mcap: 25e9, value: 40e9 }).state, 'cheap');
  assert.equal(R.mnavOf({ mcap: 80e9, value: 40e9 }).state, 'dear');
  assert.equal(R.mnavOf({ mcap: 41e9, value: 40e9 }).state, 'par');
  assert.ok(Math.abs(R.mnavOf({ mcap: 30e9, ev: 38e9, value: 40e9 }).mnavEv - 0.95) < 1e-9);
  assert.equal(R.mnavOf({ mcap: 1, value: 0 }), null);
});

test('fund premium to NAV: green under, red over, at NAV within 0.25%', () => {
  assert.equal(R.premOf(99, 100).state, 'cheap');
  assert.equal(R.premOf(101, 100).state, 'dear');
  assert.equal(R.premOf(100.1, 100).state, 'par');
  assert.equal(R.coinFundOf('IBIT'), 'BTC');
  assert.equal(R.coinFundOf('ETHA'), 'ETH');
  assert.equal(R.coinCodeOf('BTC-USD'), 'BTC');
  assert.equal(R.coinCodeOf('AAPL'), null);
});

test('a treasury company flashes green when its shares trade under its coins, with the other treasury companies', () => {
  const X = { kind: 'stock', treas: TREAS, coinPx: { BTC: { px: 50000, t: day('2026-12-14') } }, mcap: 25e9, shares: 25e9 / 62, price: 62,
    KM: { enterpriseValueTTM: 33e9 }, treasPeers: [{ t: 'MSTR', name: 'Strategy', held: '800K BTC', value: 40e9, mcap: 25e9, M: R.mnavOf({ mcap: 25e9, value: 40e9 }) },
      { t: 'XXI', name: 'Twenty One', held: '40K BTC', value: 2e9, mcap: 3e9, M: R.mnavOf({ mcap: 3e9, value: 2e9 }) }] };
  const h = R.worthHtml('MSTR', X, bars);
  assert.ok(h.includes("dr-nav dr-nav-cheap"), 'blinks green');
  assert.ok(h.includes('0.63×'), 'mNAV shown');
  assert.ok(h.includes('Against the other crypto treasury companies'));
  assert.ok(h.includes('Above its coins') && h.includes('Below its coins'));
  const dear = R.worthHtml('MSTR', Object.assign({}, X, { mcap: 90e9 }), bars);
  assert.ok(dear.includes('dr-nav dr-nav-dear'), 'blinks red when over');
  const small = R.worthHtml('MSTR', Object.assign({}, X, { mcap: 1e12, treasPeers: [] }), bars);
  assert.ok(!small.includes('dr-nav-'), 'coins a small part of the company: a line, no verdict');
});

test('a fund shows its premium or discount against the NAV of the session before the reading, and peers by assets', () => {
  const X = { kind: 'stock', etf: { nav: 62, updatedAt: '2026-12-14T07:17:00Z', expenseRatio: 0.25, assetsUnderManagement: 33e9, holdingsCount: 1 },
    fundPeers: [{ t: 'IBIT', aum: 33e9, fee: 0.25, px: 61, nav: 62, P: R.premOf(61, 62) }, { t: 'FBTC', aum: 9e9, fee: 0.25, px: 50.3, nav: 50, P: R.premOf(50.3, 50) }] };
  const h = R.worthHtml('IBIT', X, bars);
  assert.ok(h.includes('dr-nav dr-nav-cheap'), 'price 61 on Dec 11 under NAV 62: discount, green');
  assert.ok(h.includes('2026-12-11'), 'uses the session before the NAV reading');
  assert.ok(h.includes('Other bitcoin funds side by side'));
});

test('a stock is valued against its industry leaders with a count of cheaper and better measures', () => {
  const me = R.valRow({ priceToEarningsRatioTTM: 20, priceToSalesRatioTTM: 3, netProfitMarginTTM: 0.2 }, { evToEBITDATTM: 12, freeCashFlowYieldTTM: 0.05, returnOnEquityTTM: 0.3, marketCap: 1e11 });
  const peer = (pe, roe) => ({ t: 'P' + pe, mcap: 5e10, v: R.valRow({ priceToEarningsRatioTTM: pe, priceToSalesRatioTTM: 4 }, { evToEBITDATTM: 15, freeCashFlowYieldTTM: 0.03, returnOnEquityTTM: roe }) });
  const X = { kind: 'stock', R: { priceToEarningsRatioTTM: 20, priceToSalesRatioTTM: 3, netProfitMarginTTM: 0.2 }, KM: { enterpriseValueTTM: 1.1e11, grahamNumberTTM: 40, evToEBITDATTM: 12, freeCashFlowYieldTTM: 0.05, returnOnEquityTTM: 0.3 }, mcap: 1e11, price: 62, L: { P30: true },
    C: { industry: 'Widgets', as_of: '2026-12-11', industry_avg: { pe: 25, ps: 3.5 }, sp500: { agg: { pe: 24, ps: 3 } } }, peers: [peer(30, 0.1), peer(25, 0.2)] };
  const h = R.worthHtml('ME', X, bars);
  assert.ok(h.includes('Valuation against its industry'));
  assert.ok(h.includes('Peer median') && h.includes('Whole industry') && h.includes('S&amp;P 500'));
  assert.ok(h.includes('cheaper than its peers&#39; median on 4 of 4 price measures'), h.match(/dr-say>[^<]*/g));
  assert.ok(h.includes('Graham number'));
  const v = R.peerVerdict(me, { pe: 25, ps: 4, eve: 15, fy: 3, roe: 15 });
  assert.equal(v.cheap, 4); assert.equal(v.better, 1);
});

test('a coin is valued from Coin Metrics network figures, MVRV under 1 blinks green, against bitcoin and ether', () => {
  const days = Array.from({ length: 800 }, (_, i) => new Date(Date.UTC(2024, 0, 1) + i * 864e5).toISOString().slice(0, 10));
  const s = (f) => days.map((d, i) => [d, f(i)]);
  const cm = { m: { PriceUSD: s((i) => 100 - i * 0.05), CapMrktCurUSD: s((i) => 1e9 * (100 - i * 0.05)), CapMVRVCur: s((i) => 2 - i * 0.0015),
    SplyCur: s(() => 1e7), IssTotNtv: s(() => 100), IssTotUSD: s((i) => 100 * (100 - i * 0.05)), SplyExNtv: s(() => 1e6), ROI1yr: s(() => -20), AdrActCnt: s((i) => 1000 + i) } };
  const c = R.coinRead(cm, 'BTC');
  assert.ok(c.mvrv < 1 && c.mvrvRank < 5);
  assert.ok(Math.abs(c.onExchanges - 10) < 1e-9);
  assert.ok(Math.abs(c.issuance - 100 * 36500 / 1e7) < 1e-9);
  const h = R.worthHtml('BTC-USD', { kind: 'coin', code: 'BTC', coins: { BTC: c, ETH: Object.assign({}, c, { code: 'ETH', mcap: 1e10 }) } }, bars);
  assert.ok(h.includes('dr-nav dr-nav-cheap'));
  assert.ok(h.includes('Against the largest coins'));
});

test('Overview wiring, the engine and its schedule', () => {
  assert.ok(SRC.includes('profileTop(sym, F, d, R, P, spy) + worthHtml(sym, X, d)'), 'right under the market cap');
  assert.ok(SRC.includes('getJSON("data/crypto-treasuries.json")'));
  assert.ok(SRC.includes('getGz("data/warm/coinmetrics/a/"'));
  assert.ok(!/Math\.random/.test(SRC));
  assert.ok(LAMBDA.includes('companies/public_treasury/'));
  assert.ok(MAN.rules.some((r) => r.name === 'justhodl-crypto-treasuries-daily' && r.state === 'ENABLED'));
});
