'use strict';
// Khalid, 2026-12-14 03:32 UTC: "Next to the time frames you shoild have the search bar and at the end of it you should have 2 candles
// that clickingnkn it would pull chart, fundamentlas which jncludes financials , filings,. Smart money : dollar inflows and outflows,
// funds buying and selling, accumulating ... Industry etf which would have all the info about its industry etf. Watch which would.bring
// everything feom my side bar related to that stock and its industry etf"
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');
const ROOT = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(ROOT, f), 'utf8');
const SRC = read('jh-chart-dock-more.js'), DP = read('jh-chart-dock-plus.js');
const AAPL = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(ROOT, 'tests/fixtures/fundamentals-history-aapl.json.gz'))));

function load() {
  const el = () => ({ style: {}, setAttribute() {}, appendChild() {}, addEventListener() {}, classList: { add() {}, remove() {}, contains: () => false } });
  const doc = { createElement: el, head: el(), body: el(), documentElement: el(), getElementById: () => null, querySelector: () => null, addEventListener() {}, removeEventListener() {} };
  const win = { document: doc, innerWidth: 1440, innerHeight: 900 };
  const ctx = vm.createContext({ window: win, setTimeout: () => 0, setInterval: () => 0, clearInterval() {}, Math, Date, JSON, Object, Array, String, Number, isFinite, Promise, encodeURIComponent, URL });
  vm.runInContext(SRC, ctx);
  return win;
}
const W = load(), M = W.JHDockMore;

test('loaded from the side panel, opts out of the reskin, claims the data button', () => {
  assert.ok(SRC.startsWith('/* jh-chart-dock-more.js -- jh-reskin-skip'));
  assert.ok(/s\.src = "\/jh-chart-dock-more\.js\?v=\d+";/.test(DP), 'jh-chart-dock-plus.js loads it');
  assert.equal(typeof W.jhOpenDataType, 'function');
  assert.equal(W.jhOpenDataType.__jhDockMore, true, 'the two-candle button opens the new menu');
  const order = [...SRC.matchAll(/dp\.add\("(\w+)", "([^"]+)"/g)].map((m) => m[1] + ':' + m[2]);
  assert.deepEqual(order, ['smart:Smart money', 'filings:Filings', 'watch:Watch']);
  assert.ok(!/Math\.random/.test(SRC), 'real data only');
});

test('the menu has every section he asked for and keeps every older data sheet', () => {
  const secs = M.MENU.map((s) => s[0]);
  assert.deepEqual(JSON.parse(JSON.stringify(secs)), ['CHART', 'FUNDAMENTALS', 'SMART MONEY', 'INDUSTRY ETF', 'WATCH', 'ANALYSIS', 'MORE DATA']);
  const keys = M.MENU.flatMap((s) => s[1].map((i) => i[0]));
  for (const k of ['chart', 'fin', 'filings', 'smart', 'inst', 'ietf', 'watch']) assert.ok(keys.includes(k), k);
  // every key of the old flat list in jh-chart-tvsearch.js is still reachable
  for (const k of ['over', 'stats', 'val', 'fin', 'ident', 'chain', 'press', 'revx', 'qual', 'pead', 'priced', 'boom', 'sqz', 'ivol', 'inst', 'est', 'div', 'news', 'tech', 'short', 'opt', 'etf', 'hold']) assert.ok(keys.includes(k), 'old ' + k);
  assert.equal(new Set(keys).size, keys.length, 'no item twice');
});

test('ETF look-through adds each fund flow times the stock weight', () => {
  const S = { columns: ['fund', 'weight_pct', 'fund_flow_5d_usd'], funds: [['SPY', 7, 1e9], ['QQQ', 9, -2e8], ['XLK', 14, null]] };
  const r = M.etfLookThrough(S);
  assert.equal(r.n, 2);
  assert.ok(Math.abs(r.usd - (7e7 - 1.8e7)) < 1);
  assert.equal(M.etfLookThrough({ columns: ['fund'], funds: [] }), null);
});

test('13F concentration from the largest holders', () => {
  const T = { summary: { holders: 4000, value: 1000 }, columns: ['manager', 'value_usd'], holders: [['A', 100], ['B', 80], ['C', 50], ['D', 20], ['E', 10], ['F', 5]] };
  const c = M.concentration(T);
  assert.equal(c.top1, 10); assert.equal(c.top5, 26); assert.equal(c.top10, 26.5);
  assert.equal(M.concentration({}), null);
});

test('filing history from the company filings: 10-K and 10-Q, newest first, no comparatives or doubled Q4', () => {
  const r = M.periodicReports(AAPL);
  assert.ok(r.length > 40);
  assert.equal(r[0].date, '2026-11-03'); assert.equal(r[0].form, '10-K');
  assert.ok(r[0].rev > 3e11, 'FY2026 revenue');
  assert.ok(!r.some((x) => /^FY200[78]/.test(x.period)), 'comparative years left out');
  assert.equal(r.filter((x) => x.date === '2026-11-03').length, 1, 'Q4 is in the 10-K');
  for (let i = 1; i < r.length; i++) assert.ok(r[i - 1].date >= r[i].date);
  assert.ok(r.some((x) => x.form === '10-Q'));
});

test('SEC links only to sec.gov', () => {
  assert.ok(M.secUrl('https://www.sec.gov/Archives/edgar/data/320193/x.htm'));
  assert.equal(M.secUrl('https://evil.example/www.sec.gov'), null);
  assert.equal(M.secUrl('http://www.sec.gov/x'), null);
  assert.equal(M.secUrl('javascript:alert(1)'), null);
});

test('quote for the side bar card from the last two daily bars', () => {
  const q = M.quoteFromBars([{ time: Date.parse('2026-12-11T21:00:00Z') / 1000, close: 100 }, { time: Date.parse('2026-12-12T21:00:00Z') / 1000, close: 102 }]);
  assert.equal(q.last, 102); assert.equal(q.chg, 2); assert.ok(Math.abs(q.chg_pct - 2) < 1e-9); assert.equal(q.last_date, '2026-12-12');
  assert.equal(M.quoteFromBars([{ time: 1, close: 1 }]), null);
});

test('smart money tab: verdict, money in and out, concentration, short side and the industry fund', () => {
  const x = { as_of: '2026-12-12', score: 32, prev_score: 20, verdict: 'accumulation', buying: ['tape'], selling: ['insiders'], mcap: 3.9e12,
    legs: { tape: { s: 0.5, label: 'Tape', weight: 0.22, why: 'CMF up' }, insiders: { s: -0.4, label: 'Insiders', weight: 0.12, why: '9 sales' } },
    tape_detail: { score: 40, label: 'Accumulation', cmf21: 0.08, cmf63: 0.05, ud50: 1.3, acc_days: 7, dist_days: 3, delta_21: 12, date: '2026-12-12' },
    short: { shares: 1.2e8, pct_float: 0.8, days_to_cover: 2.1 }, borrow: { fee: 0.25, available: 5e6 }, ftd: { usd: 3e7, sh: 1e5 } };
  const T = { period: '2026Q3', summary: { holders: 5000, holders_before: 4900, value: 1000, net_usd: 2e9, bought_usd: 9e9, sold_usd: 7e9, pct_out: 62, added: 10, cut: 5, new: 2, closed: 1 }, columns: ['manager', 'value_usd', 'change_usd', 'status'], holders: [['Vanguard', 100, 5, 'added']] };
  const S = { n_funds: 300, etf_value_usd: 5e11, pct_of_shares_out: 12.5, columns: ['fund', 'weight_pct', 'fund_flow_5d_usd'], funds: [['SPY', 7, 1e9]] };
  const fx = { score: -10, verdict: 'mixed', fund: { as_of: '2026-12-12', w1: 1e8, w5: -3e8, w20: 9e8, w60: 2e9, p5: -0.4, p20: 1.1, aum: 7e10, run: -2 }, legs: {} };
  const h = M.smartTab('AAPL', x, T, S, 'XLK', fx, [['MSFT', 'Microsoft', 13.1], ['NVDA', 'Nvidia', 12.4]]);
  for (const s of ['Every footprint', 'Money in and out', 'ETFs holding it', '13F managers', 'Accumulating or distributing', 'Concentration in professional portfolios', 'The short side', 'Industry fund', 'data-dr-sym=\'XLK\'', '+$70.0M', 'bullish', 'Leaders of XLK', 'dr-ld'])
    assert.ok(h.includes(s), s);
  assert.ok(M.smartTab('ZZZZ', null, null, null, null, null).includes('No smart money'));
});

test('filings tab: reports, Form 4 trades and EDGAR link', () => {
  const ins = { n_buys: 0, n_sells: 2, total_dollars_buy: 0, total_dollars_sell: 5e6, generated_at: '2026-12-13T00:00:00Z', transactions: [{ date: '2026-12-01', filer: 'Cook Timothy', role: 'CEO', direction: 'SELL', shares: 10000, price: 250 }] };
  const I = { all_tickers: [{ ticker: 'AAPL', events: [{ filed_at: '2026-12-02', form: '8-K', filing_url: 'https://www.sec.gov/a.htm', desc: 'Item 5.02' }, { filed_at: '2026-12-01', form: '8-K', filing_url: 'https://bad.example/a.htm' }] }] };
  const h = M.filingsTab('AAPL', AAPL, ins, I);
  for (const s of ['Annual and quarterly reports', '10-K', '10-Q', 'Insider trades', 'Cook Timothy', 'https://www.sec.gov/a.htm', 'www.sec.gov/cgi-bin/browse-edgar']) assert.ok(h.includes(s), s);
  assert.ok(!h.includes('bad.example'), 'no non-SEC links');
});

test('watch tab puts the stock and its industry fund side by side', () => {
  const h = M.watchHtml('AAPL', { score: 30 }, 'XLK', null);
  assert.equal(M.scopeCss('#jhwl .tvd{a:1}#jhwl .wl-det .px{b:2}#jhwl{--bg:#000;display:none}#jhwlx{d:4}#watch.jhwl-on>:not(#jhwl):not(#w-split){display:none!important}#jhwl .a,#other .b{e:5}@container (max-width:360px){#jhwl .c{f:6}}#jhwl.wl-many .wl-logo{display:none!important}'),
    '#jh-dp .dm-watchc .tvd{a:1}#jh-dp .dm-watchc .px{b:2}#jh-dp .dm-watchc{--bg:#000}#jh-dp .dm-watchc .a{e:5}@container (max-width:360px){#jh-dp .dm-watchc .c{f:6}}#jh-dp .dm-watchc.wl-many .wl-logo{display:none!important}');
  assert.ok(h.includes("data-dm-watch='AAPL'") && h.includes("data-dm-watch='XLK'"));
  assert.ok(SRC.includes('/jh-tv-details.js?v=20261006e') && SRC.includes('/jh-tv-signals.js?v=20261007b'), 'same card as the side bar');
});
