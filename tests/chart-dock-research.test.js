'use strict';
// Khalid, 2026-12-14 02:41 UTC: "At the bottom bar next to Overview you should add financials which would pull all financials once we
// click on it. And you should ads another tab called visuals ... compare the stock price historically tonits financials and metrics ...
// another tab called Institutional which would show etfs inflows and outflows, 13f filings ... aother tab for industry etf ... make sure
// you have beta. In all the different etfs make sure you clearly post its leaders"
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');
const ROOT = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(ROOT, f), 'utf8');
const SRC = read('jh-chart-dock-research.js'), DP = read('jh-chart-dock-plus.js');
const AAPL = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(ROOT, 'tests/fixtures/fundamentals-history-aapl.json.gz'))));
const JPM = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(ROOT, 'tests/fixtures/fundamentals-history-jpm.json.gz'))));
const CMP = JSON.parse(read('desktop/test/fixtures/compare-AAPL.json'));

function load() {
  const win = { document: {}, localStorage: { getItem: () => null, setItem() {} } };
  const ctx = vm.createContext({ window: win, setTimeout: () => 0, Math, Date, JSON, Object, Array, String, Number, isFinite, Promise, encodeURIComponent });
  vm.runInContext(SRC, ctx);
  return win.JHDockResearch;
}
// Deterministic daily bars for the drawing checks (a steady climb with a slow wave; not shown anywhere).
function bars(fromIso, toIso, start, perYear, seed) {
  const out = []; let t = Date.parse(fromIso + 'T21:00:00Z') / 1000; const end = Date.parse(toIso + 'T21:00:00Z') / 1000; let i = 0;
  while (t <= end) { const dow = new Date(t * 1000).getUTCDay(); if (dow && dow < 6) { const c = start * Math.pow(1 + perYear, i / 252) * (1 + 0.08 * Math.sin(i / (17 + seed))); out.push({ time: t, open: c, high: c * 1.01, low: c * 0.99, close: c, volume: 1e6 }); i++; } t += 86400; }
  return out;
}
const R = load();

test('loads after jh-chart-dock-plus.js and registers six tabs in order after Overview', () => {
  assert.ok(SRC.startsWith('/* jh-chart-dock-research.js -- jh-reskin-skip'), 'opts out of the site reskin on line 1');
  const order = [...SRC.matchAll(/dp\.add\("(\w+)", "([^"]+)"/g)].map((m) => m[1] + ':' + m[2]);
  assert.deepEqual(order, ['fin:Financials', 'vis:Visuals', 'val:Valuation', 'inst:Institutional', 'ietf:Industry ETF', 'peers:Peers']);
  assert.ok(/\}, "over"\);[\s\S]*\}, "fin"\);[\s\S]*\}, "vis"\);[\s\S]*\}, "val"\);[\s\S]*\}, "inst"\);[\s\S]*\}, "ietf"\);/.test(SRC), 'each after the one before');
  assert.ok(DP.includes('s.src = "/jh-chart-dock-research.js?v='), 'dock-plus loads it');
  assert.ok(DP.includes('var DROP = ["screen", "trade", "test", "notes", "keys"]'), 'Financials is back on the row');
  assert.ok(DP.includes('root.jhDockPlus = { open: open, close: close, add: add, redraw: redraw, api: api'));
});
test('reads only data the system already publishes, and makes nothing up', () => {
  ['"data/warm/fundamentals-history/t/"', '"data/stock-compare/t/"', '"data/institutions/t/"', '"data/etf-universe/s/"', '"data/etf-universe/f/"', '"data/stock-order.json"']
    .forEach((p) => assert.ok(SRC.includes(p), p));
  assert.ok(!/Math\.random/.test(SRC) && !/Math\.random/.test(DP));
  assert.ok(!/#2962ff|#1c1f26|#0a0b0e/i.test(SRC), 'stays in the site palette');
});
test('Financials shows every statement, newest first, with a trailing twelve months column', () => {
  R.ST.finAx = 'y'; R.ST.finSt = 'income'; R.ST.finView = 'v';
  const h = R.financials('AAPL', AAPL);
  assert.ok(h.includes('>Revenue<') && h.includes('>Net income<') && h.includes('>EPS diluted<'));
  const heads = [...h.matchAll(/<th title='Period ending ([0-9-]+)/g)].map((m) => m[1]);
  assert.ok(heads.length >= 5 && heads[0] > heads[heads.length - 1], 'newest year first');
  ['balance', 'cash', 'ratios'].forEach((st) => { R.ST.finSt = st; const x = R.financials('AAPL', AAPL); assert.ok(!x.includes('Nothing filed on this statement'), st); });
  R.ST.finSt = 'cash'; assert.ok(R.financials('AAPL', AAPL).includes('>Free cash flow<'));
  R.ST.finAx = 'q'; R.ST.finSt = 'income'; R.ST.finView = 'g'; assert.ok(/class='jup'>\+|class='jdn'>−/.test(R.financials('AAPL', AAPL)), 'growth view');
  R.ST.finAx = 'y'; R.ST.finView = 'v'; R.ST.finSt = 'income';
  const j = R.financials('JPM', JPM); assert.ok(j.includes('>Net income<') && !j.includes('>Cost of revenue<'), 'a bank shows the lines it files');
});
test('per-share history uses only quarters already filed (no look-ahead) and splits are on today\'s shares', () => {
  const d = bars('2012-01-03', '2026-12-11', 15, 0.18, 0);
  const H = R.perShareHistory(AAPL, d);
  assert.ok(H.length > 100);
  H.forEach((r) => { const q = AAPL.quarters[r.q]; assert.ok((q.filed || q.end) <= new Date(r.t * 1000).toISOString().slice(0, 10)); });
  const last = H[H.length - 1];
  assert.ok(last.eps > 3 && last.eps < 20, 'AAPL trailing EPS on today\'s shares: ' + last.eps);
  const M = R.multiples(H); assert.ok(M.some((m) => m.pe > 5 && m.pe < 80) && M.some((m) => m.ps > 0));
});
test('Visuals, Valuation and Peers draw from the real files', () => {
  const d = bars('2012-01-03', '2026-12-11', 15, 0.18, 0);
  R.ST.visFun = 'eps'; R.ST.visSpan = 'all'; R.ST.visAx = 'y';
  const v = R.visuals('AAPL', AAPL, d);
  assert.ok(v.includes('Price against its fundamentals') && v.includes('<svg') && v.includes('P/E then → now') && v.includes('Margins %'));
  const val = R.valuation('AAPL', AAPL, d, CMP);
  assert.ok(val.includes('Today against its own past') && val.includes('>P/E<') && val.includes('Where today ranks'));
  const series = [{ name: 'AAPL', color: '#F0B429', pts: d.slice(-250).map((b) => [b.time, b.close]) }];
  const p = R.peersTab('AAPL', CMP, series, { AAPL: true, MSFT: true });
  assert.ok(p.includes('Industry (') && p.includes('S&P 500') && p.includes('leader'));
  (CMP.peers || []).forEach((x) => assert.ok(p.includes("data-dr-sym='" + x.t + "'"), x.t));
});
test('beta, correlation and up/down beta come out right on known series', () => {
  const ra = {}, rb = {};
  for (let i = 0; i < 300; i++) { const k = 'd' + String(i).padStart(4, '0'); const x = 0.01 * Math.sin(i * 1.7) + 0.004 * Math.cos(i * 0.31); rb[k] = x; ra[k] = 1.5 * x; }
  const b = R.betaOf(ra, rb, 252);
  assert.ok(Math.abs(b.beta - 1.5) < 1e-9 && Math.abs(b.corr - 1) < 1e-9 && Math.abs(b.up - 1.5) < 1e-9 && Math.abs(b.down - 1.5) < 1e-9);
  assert.equal(b.n, 252);
});
test('Institutional and Industry ETF show the funds, their money in and out, beta and the leaders', () => {
  const T = { period: '2026-09-30', prior: '2026-06-30', summary: { holders: 100, holders_before: 90, pct_out: 60, value: 2e12, net_usd: 5e9, bought_usd: 9e9, sold_usd: 4e9, new: 12, closed: 2, added: 50, cut: 30, put_holders: 5, call_holders: 7 },
    columns: ['cik', 'manager', 'shares', 'value_usd', 'change_sh', 'change_pct', 'change_usd', 'status'],
    holders: [[1, 'Vanguard Group', 1e9, 2e11, 1e6, 0.1, 2e8, 'added']], buyers: [], sellers: [], quarters: [['2026-06-30', 90, 9e9, 1e12], ['2026-09-30', 100, 1e10, 2e12]] };
  const S = { n_funds: 2, etf_shares: 1e8, etf_value_usd: 2e10, pct_of_shares_out: 1.2, columns: ['fund', 'name', 'issuer', 'shares', 'weight_pct', 'value_usd', 'fund_flow_5d_usd', 'fund_aum_usd'],
    funds: [['XLK', 'Technology Select', 'SSGA', 5e7, 12, 1e10, 1e9, 7e10], ['QQQ', 'Invesco QQQ', 'Invesco', 5e7, 8, 1e10, -5e8, 3e11]] };
  const F = { name: 'Technology Select Sector SPDR', issuer: 'SSGA', aum: 7e10, w1: 1e8, w5: 1e9, w20: -2e9, p5: 1.4, p20: -2.8, run: 3,
    series: Array.from({ length: 20 }, (_, i) => ['2026-11-' + String(i + 1).padStart(2, '0'), (i % 3 - 1) * 1e8, 0, 0, 'x']),
    holdings: { as_of: '2026-12-10', source: 'issuer', n: 3, columns: ['ticker', 'name', 'weight_pct', 'shares', 'value_usd'], rows: [['NVDA', 'NVIDIA', 14, 0, 1e10], ['AAPL', 'Apple', 12, 0, 9e9], ['ZZZ', 'Small', 1, 0, 1e8]] } };
  const L = { NVDA: true, AAPL: true };
  const h = R.institutional('AAPL', T, S, L, { XLK: F });
  assert.ok(h.includes('13F managers') && h.includes('ETF money in, 5 days') && h.includes("data-dr='etf=XLK'") && h.includes('dr-ld'));
  assert.ok(h.includes('+$80.0M'), 'look-through: 1e9*12% - 5e8*8% = $80M');
  const d = bars('2019-01-02', '2026-12-11', 50, 0.2, 0), e = bars('2019-01-02', '2026-12-11', 60, 0.15, 3), spy = bars('2019-01-02', '2026-12-11', 250, 0.1, 5);
  const api = { dailyRets: (x) => { const o = {}; for (let i = 1; i < x.length; i++) o[new Date(x[i].time * 1000).toISOString().slice(0, 10)] = x[i].close / x[i - 1].close - 1; return o; } };
  const g = R.industryEtf('AAPL', 'XLK', { d, e, spy, F, L, C: CMP, opts: [['XLK', 'technology sector']], weight: 12, movers: [{ t: 'NVDA', w: 14, m1: 3, m3: 9, ytd: 30 }], api });
  ['Beta and correlation', 'AAPL vs XLK', 'XLK vs S&amp;P 500', 'Relative strength', 'XLK leaders', 'Leading and lagging', 'this stock', 'money in and out'].forEach((s) => assert.ok(g.includes(s), s));
});
