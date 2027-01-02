'use strict';
const test = require('node:test');
const assert = require('node:assert');
const S = require('../src/main/stockread');
// Real NVDA figures (last nine quarters of SEC filings, its share flows desk row, its smart money doc), cut down.
const FX = require('./fixtures-stockread.json');

const DAY = 86400;
function proxyBars(closes, start = Date.UTC(2024, 0, 1) / 1000) {
  const out = []; let t = start;
  for (const c of closes) {
    while ([0, 6].includes(new Date(t * 1000).getUTCDay())) t += DAY;
    out.push({ time: t, open: c * 0.995, high: c * 1.01, low: c * 0.99, close: c, value: 1000 });
    t += DAY;
  }
  return { bars: out };
}
const line = (n, from, step) => Array.from({ length: n }, (_, i) => from + i * step);
const T = require('../src/shared/technicals');

test('industryFund: the industry fund first, then the sector fund, never itself', () => {
  assert.strictEqual(S.industryFund('Technology', 'Semiconductors', 'NVDA').t, 'SMH');
  assert.strictEqual(S.industryFund('Technology', 'Semiconductors', 'NVDA').level, 'industry');
  const a = S.industryFund('Technology', 'Consumer Electronics', 'AAPL');
  assert.strictEqual(a.t, 'XLK'); assert.strictEqual(a.level, 'sector');
  assert.strictEqual(S.industryFund('Technology', 'Semiconductors', 'SMH').t, 'XLK');
  assert.strictEqual(S.industryFund('', '', 'X'), null);
});

test('fundamentalsRead on real NVDA filings: P/E, P/S, P/FCF and growth', () => {
  const flows = S.flowsIndex(FX.flows);
  const f = S.fundamentalsRead(FX.fh, flows.get('NVDA'), 180);
  assert.strictEqual(f.quarter, '2027 Q2');
  assert.strictEqual(f.quarterEnd, '2026-07-26');
  assert.ok(Math.abs(f.pe - 180 / (1.30 + 1.76 + 2.39 + 2.46)) < 0.2, 'P/E ' + f.pe);
  assert.ok(f.ps > 10 && f.ps < 20, 'P/S ' + f.ps);
  assert.ok(f.pfcf > 20 && f.pfcf < 50, 'P/FCF ' + f.pfcf);
  assert.ok(Math.abs(f.revQYoy - (96221 / 46743 - 1) * 100) < 0.2, 'revenue yoy ' + f.revQYoy);
  assert.ok(f.revTtmYoy > 70 && f.revTtmYoy < 100);
  assert.ok(f.gross > 74 && f.gross < 76);
  assert.strictEqual(S.fundamentalsRead(null, null, 180), null);
});

test('issuanceRead and offExchangeRead on real rows', () => {
  const flows = S.flowsIndex(FX.flows);
  const q = S.issuanceRead(flows.get('NVDA'), FX.flows.price_day);
  assert.ok(q.read);
  assert.ok(q.buyback > 1e9, 'buybacks ' + q.buyback);
  assert.ok(q.shYoy != null);
  const o = S.offExchangeRead(FX.smart);
  assert.ok(o.off > o.ats && o.ats > 0);
  assert.ok(Math.abs(o.retail - (o.off - o.ats)) < 0.11);
  assert.strictEqual(S.offExchangeRead({}), null);
});

test('priceRead: trend, 200-day, range, volatility and candles from bars', () => {
  const bars = T.barsOf(proxyBars(line(300, 100, 0.4)));
  const bench = T.barsOf(proxyBars(line(300, 100, 0.2)));
  const p = S.priceRead(bars, bench);
  assert.strictEqual(p.trend.label, 'Bullish');
  assert.ok(p.range.ma200 < p.range.ma50 && p.range.ma50 < p.last);
  assert.ok(p.range.hi >= p.last && p.range.lo < p.range.ma200);
  assert.ok(p.vsSpx.y > 0, 'beats the S&P');
  assert.ok(p.vol && p.candles && p.candles.bars === 20);
  assert.strictEqual(S.priceRead(bars.slice(0, 10), bench), null);
});

test('build: a stock gets industry, fundamentals and shares; a fund gets none of those', () => {
  const bars = T.barsOf(proxyBars(line(300, 100, 0.4)));
  const flows = S.flowsIndex(FX.flows);
  const st = S.build('NVDA', 'stock', { bars, bench: bars, smart: FX.smart, fundBars: bars, fundSmart: { verdict: 'BUYING', score: 20, fund: { w20: 5e8 } }, fh: FX.fh, flow: flows.get('NVDA'), flowsDay: FX.flows.price_day });
  assert.strictEqual(st.industry.t, 'SMH');
  assert.strictEqual(st.industry.smart.flow20, 5e8);
  assert.ok(st.fundamentals.pe > 0 && st.issuance && st.offExchange && st.price.trend);
  const fd = S.build('SPY', 'fund', { bars, bench: bars, smart: { kind: 'etf' } });
  assert.strictEqual(fd.industry, null); assert.strictEqual(fd.fundamentals, null); assert.strictEqual(fd.issuance, null);
});

test('StockRead.show fetches bars, the smart doc and, for a stock, its filings and industry fund', async () => {
  const seen = [];
  const bars = proxyBars(line(300, 100, 0.4));
  const docs = { 'data/smart-money-footprints/t/NVDA.json': FX.smart, [S.FLOWS_DOC]: FX.flows, [S.FH_DOC('NVDA')]: FX.fh };
  let pushed = null;
  const sr = new S.StockRead({
    fetchDoc: async (p) => { seen.push(p); return docs[p] || null; },
    fetchJson: async (u) => { seen.push(u); return bars; },
    proxy: 'http://x', log: () => {}, onChange: (x) => { pushed = x; },
  });
  const r = await sr.show('NVDA');
  assert.strictEqual(r.kind, 'stock');
  assert.strictEqual(r.industry.t, 'SMH');
  assert.ok(seen.some(u => /symbol=SMH/.test(u)) && seen.some(u => /symbol=SPY/.test(u)));
  assert.strictEqual(pushed, r);
  assert.strictEqual(await sr.show('BTCUSDT') === null || (await sr.show('BTCUSDT')) === null, true);
});

test('the stock compare read is fetched for a stock and kept only when it is about that ticker', async () => {
  const CMP = require('./fixtures-stockcompare.json');
  assert.strictEqual(S.compareRead(CMP, 'NVDA'), CMP);
  assert.strictEqual(S.compareRead(CMP, 'AMD'), null);
  assert.strictEqual(S.compareRead({ t: 'NVDA' }, 'NVDA'), null);
  assert.strictEqual(S.COMPARE_DOC('NVDA'), 'data/stock-compare/t/NVDA.json');
  const bars = proxyBars(line(300, 100, 0.4));
  const docs = { 'data/smart-money-footprints/t/NVDA.json': FX.smart, [S.FLOWS_DOC]: FX.flows, [S.FH_DOC('NVDA')]: FX.fh, [S.COMPARE_DOC('NVDA')]: CMP };
  const sr = new S.StockRead({ fetchDoc: async (p) => docs[p] || null, fetchJson: async () => bars, proxy: 'http://x', log: () => {} });
  const r = await sr.show('NVDA');
  assert.strictEqual(r.compare.verdict.choice, CMP.verdict.choice);
  assert.deepStrictEqual(Object.keys(r.compare.shares.windows).sort(), ['m1', 'm6', 'q1', 'w1', 'y1']);
  delete docs[S.COMPARE_DOC('NVDA')];
  sr.docs.clear();
  assert.strictEqual((await sr.show('NVDA')).compare, null);
});
