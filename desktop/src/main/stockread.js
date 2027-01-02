'use strict';
// "Price, industry and fundamentals" for the stock or fund on the chart, shown in This stock / This fund under the
// engines' rows (which stay as they are, in brief.js). Every figure comes from free data the site already has:
//   - daily bars from the data proxy (the same bars chart.html draws): trend, the 50/200-day averages and their
//     crosses, double tops and bottoms, head and shoulders, volatility, candle strength, early turn signs, and
//     returns against the S&P 500 (SPY);
//   - the industry fund: the ETF that tracks the stock's industry (or its SPDR sector fund), with its own bars and
//     the smart money engine's read on it;
//   - the company's own SEC filings (data/warm/fundamentals-history/t/<T>.json.gz): P/E, P/S, P/FCF, revenue and
//     earnings growth, margins;
//   - the share flows desk (data/share-flows-desk/table.json): share count change, buybacks, stock issued, stock
//     pay, dividends, insider buying and selling;
//   - the smart money engine's FINRA read: how much of the volume fills off the exchanges (retail orders and dark
//     pools). FINRA does not say whether that volume was buying or selling, so neither does the app.
// A part without data is left out; nothing is estimated or filled in. The functions above the class are pure.

const T = require('../shared/technicals');
const { briefSymbol, assetKey } = require('./brief');
const { profileFrom } = require('./stockodds');

const CACHE_MS = 15 * 60 * 1000;
const FLOWS_MS = 6 * 60 * 60 * 1000;
const FLOWS_DOC = 'data/share-flows-desk/table.json';
const FH_DOC = (t) => `data/warm/fundamentals-history/t/${t}.json.gz`;
// The stock against its industry, its fund and the S&P 500 (justhodl-stock-compare, daily 23:40 UTC).
const COMPARE_DOC = (t) => `data/stock-compare/t/${t}.json`;
const SMART_DOC = (t) => `data/smart-money-footprints/t/${t}.json`;
// Kinds of stock after past months like today (justhodl-category-odds, daily 21:55 UTC) and its month calendar.
const HOLD_FUND_DOC = (t) => `data/etf-holdings/f/${t}.json`;     // justhodl-etf-holdings: every line of a fund, what it added and cut
const HOLD_STOCK_DOC = (t) => `data/etf-holdings/s/${t}.json`;    // and every fund holding a stock, with what each did
const ODDS_DOC = 'data/category-odds.json';
const ODDS_CAL = 'data/category-odds/calendar.json';
const BENCH = 'SPY';

// The SPDR sector fund for each sector, and a fund that follows the industry more closely where a widely
// traded one exists. Names as the smart money engine spells the sectors and industries.
const SECTOR_ETF = {
  'Technology': 'XLK', 'Communication Services': 'XLC', 'Healthcare': 'XLV', 'Consumer Cyclical': 'XLY',
  'Industrials': 'XLI', 'Financial Services': 'XLF', 'Energy': 'XLE', 'Consumer Defensive': 'XLP',
  'Utilities': 'XLU', 'Basic Materials': 'XLB', 'Real Estate': 'XLRE',
};
const INDUSTRY_ETF = {
  'Semiconductors': ['SMH', 'semiconductors'],
  'Software - Infrastructure': ['IGV', 'software'], 'Software - Application': ['IGV', 'software'], 'Software - Services': ['IGV', 'software'],
  'Internet Content & Information': ['FDN', 'internet'],
  'Biotechnology': ['XBI', 'biotech'],
  'Banks - Regional': ['KRE', 'regional banks'], 'Banks - Diversified': ['KBE', 'banks'],
  'Aerospace & Defense': ['ITA', 'aerospace and defense'],
  'Oil & Gas Exploration & Production': ['XOP', 'oil and gas producers'],
  'Oil & Gas Equipment & Services': ['OIH', 'oil services'], 'Oil & Gas Drilling': ['OIH', 'oil services'],
  'Oil & Gas Midstream': ['AMLP', 'pipelines'],
  'Gold': ['GDX', 'gold miners'], 'Other Precious Metals': ['GDX', 'gold miners'], 'Silver': ['SIL', 'silver miners'],
  'Copper': ['COPX', 'copper miners'], 'Steel': ['SLX', 'steel'], 'Aluminum': ['XME', 'metals and mining'], 'Industrial Materials': ['XME', 'metals and mining'], 'Coal': ['XME', 'metals and mining'],
  'Uranium': ['URA', 'uranium'], 'Solar': ['TAN', 'solar'],
  'Medical - Devices': ['IHI', 'medical devices'], 'Medical - Instruments & Supplies': ['IHI', 'medical devices'],
  'Medical - Healthcare Plans': ['IHF', 'health care providers'], 'Medical - Care Facilities': ['IHF', 'health care providers'],
  'Drug Manufacturers - General': ['XPH', 'pharmaceuticals'], 'Drug Manufacturers - Specialty & Generic': ['XPH', 'pharmaceuticals'], 'Medical - Pharmaceuticals': ['XPH', 'pharmaceuticals'],
  'Specialty Retail': ['XRT', 'retail'], 'Apparel - Retail': ['XRT', 'retail'], 'Discount Stores': ['XRT', 'retail'], 'Department Stores': ['XRT', 'retail'],
  'Home Improvement': ['XRT', 'retail'], 'Grocery Stores': ['XRT', 'retail'], 'Auto - Dealerships': ['XRT', 'retail'],
  'Residential Construction': ['ITB', 'homebuilders'],
  'Airlines, Airports & Air Services': ['JETS', 'airlines'],
  'Insurance - Diversified': ['KIE', 'insurance'], 'Insurance - Property & Casualty': ['KIE', 'insurance'], 'Insurance - Life': ['KIE', 'insurance'],
  'Insurance - Brokers': ['KIE', 'insurance'], 'Insurance - Reinsurance': ['KIE', 'insurance'], 'Insurance - Specialty': ['KIE', 'insurance'],
  'Asset Management': ['KCE', 'capital markets'], 'Financial - Capital Markets': ['KCE', 'capital markets'], 'Investment - Banking & Investment Services': ['KCE', 'capital markets'],
  'Financial - Data & Stock Exchanges': ['KCE', 'capital markets'],
  'Railroads': ['IYT', 'transports'], 'Trucking': ['IYT', 'transports'], 'Integrated Freight & Logistics': ['IYT', 'transports'],
  'Telecommunications Services': ['IYZ', 'telecom'],
  'REIT - Mortgage': ['REM', 'mortgage REITs'],
  'Engineering & Construction': ['PAVE', 'infrastructure'], 'Construction Materials': ['PAVE', 'infrastructure'],
  'Agricultural Inputs': ['MOO', 'agribusiness'],
};

const num = (v) => (typeof v === 'number' && isFinite(v) ? v : null);
const str = (v) => (typeof v === 'string' && v.trim() ? v.trim() : '');
const round = (v, d = 1) => (v == null ? null : Math.round(v * Math.pow(10, d)) / Math.pow(10, d));

function industryFund(sec, ind, self) {
  const hit = INDUSTRY_ETF[str(ind)];
  if (hit && hit[0] !== self) return { t: hit[0], what: hit[1], level: 'industry', industry: str(ind), sector: str(sec) };
  const s = SECTOR_ETF[str(sec)];
  if (s && s !== self) return { t: s, what: str(sec).toLowerCase() + ' sector', level: 'sector', industry: str(ind), sector: str(sec) };
  return null;
}

// Return over n calendar days, in percent.
function retOver(bars, days) {
  if (!bars || bars.length < 2) return null;
  const last = bars[bars.length - 1], cut = last.t - days * 86400000;
  for (let i = bars.length - 1; i >= 0; i--) if (bars[i].t <= cut) return (last.c / bars[i].c - 1) * 100;
  return null;
}
// Against the benchmark: the stock's return minus the S&P 500's, in percentage points.
function relative(bars, bench) {
  const out = {};
  for (const [k, d] of [['m', 30], ['q', 91], ['y', 365]]) {
    const a = retOver(bars, d), b = retOver(bench, d);
    out[k] = a == null || b == null ? null : round(a - b, 1);
  }
  return out;
}

function priceRead(bars, bench) {
  if (!bars || bars.length < 30) return null;
  const last = bars[bars.length - 1], year = bars.slice(-252);
  const hi = Math.max(...year.map(b => b.h)), lo = Math.min(...year.map(b => b.l));
  const xs = T.closes(bars);
  return {
    last: last.c, asOf: T.isoDay(last.t),
    chg: T.periodChanges(bars, 'pct'),
    vsSpx: bench && bench.length ? relative(bars, bench) : null,
    range: { hi: round(hi, 2), lo: round(lo, 2), ma50: round(T.smaAt(xs, 50), 2), ma200: round(T.smaAt(xs, 200), 2) },
    trend: T.trend(bars), cross: T.lastCross(bars), signs: T.reversalSigns(bars),
    patterns: T.patterns(bars), vol: T.volatility(bars), candles: T.candles(bars, 20),
  };
}

function industryRead(fund, bars, bench, smart) {
  if (!fund) return null;
  const p = bars && bars.length >= 30 ? bars : null;
  const v = smart && str(smart.verdict);
  if (!p && !v) return { ...fund, missing: true };
  return {
    ...fund,
    name: smart && str(smart.n) || '',
    last: p ? p[p.length - 1].c : null, asOf: p ? T.isoDay(p[p.length - 1].t) : '',
    chg: p ? T.periodChanges(p, 'pct') : null,
    vsSpx: p && bench && bench.length ? relative(p, bench) : null,
    trend: p ? T.trend(p) : null,
    smart: v ? { verdict: v, score: num(smart.score), flow20: smart.fund && num(smart.fund.w20) } : null,
  };
}

// A filed cell: [value, filed] or [first, filed, newest, day]: the newest value.
function cellVal(c) { return Array.isArray(c) ? num(c.length >= 4 ? c[2] : c[0]) : num(c); }
function lastN(arr, n) {
  const out = [];
  for (let i = arr.length - 1; i >= 0 && out.length < n; i--) out.unshift(arr[i]);
  return out;
}
function sumLast(arr, n, from) {
  const end = from == null ? arr.length : from;
  if (end < n) return null;
  let s = 0;
  for (let i = end - n; i < end; i++) { if (arr[i] == null) return null; s += arr[i]; }
  return s;
}

function fundamentalsRead(fh, flow, price) {
  if (!fh || !fh.items || !Array.isArray(fh.quarters) || !fh.quarters.length) return null;
  const it = fh.items, nq = fh.quarters.length;
  const q = (k) => { const x = it[k]; if (!x || !Array.isArray(x.q)) return []; return x.q.map(cellVal); };
  const qa = (k) => { const x = it[k]; return x && Array.isArray(x.qa) && x.qa.length === nq ? x.qa.map(num) : q(k); };
  const rev = q('revenue'), eps = qa('eps_diluted'), ocf = q('operating_cash_flow'), capex = q('capex'), ni = q('net_income');
  // the last quarter with revenue filed
  let end = nq; while (end > 0 && rev[end - 1] == null) end--;
  if (end < 4) return null;
  const qtr = fh.quarters[end - 1];
  const revTtm = sumLast(rev, 4, end), revTtmBefore = sumLast(rev, 4, end - 4);
  const epsTtm = sumLast(eps, 4, end);
  const fcf = (ocf.length === nq && capex.length === nq) ? (() => { let s = 0; for (let i = end - 4; i < end; i++) { if (ocf[i] == null) return null; s += ocf[i] - Math.abs(capex[i] || 0); } return s; })() : null;
  const shares = flow && num(flow.shares_outstanding);
  const px = num(price) != null ? price : flow && num(flow.price);
  const mcap = px != null && shares ? px * shares : flow && num(flow.market_cap);
  const yoy = (arr) => (end >= 5 && arr[end - 1] != null && arr[end - 5] != null && arr[end - 5] > 0 ? round((arr[end - 1] / arr[end - 5] - 1) * 100, 1) : null);
  const m = (fh.metrics && fh.metrics.q) || {};
  const mAt = (k) => (Array.isArray(m[k]) && m[k].length === nq ? num(m[k][end - 1]) : null);
  return {
    quarter: qtr ? `${qtr.fy} Q${qtr.q}` : '', quarterEnd: qtr ? str(qtr.end) : '', filed: qtr ? str(qtr.filed) : '',
    price: px, mcap,
    pe: epsTtm != null && epsTtm > 0 && px != null ? round(px / epsTtm, 1) : null, epsTtm: round(epsTtm, 2), loss: epsTtm != null && epsTtm <= 0,
    ps: mcap && revTtm ? round(mcap / revTtm, 1) : null,
    pfcf: mcap && fcf != null && fcf > 0 ? round(mcap / fcf, 1) : null,
    revTtm, revQYoy: yoy(rev), revTtmYoy: revTtm && revTtmBefore ? round((revTtm / revTtmBefore - 1) * 100, 1) : null,
    epsQYoy: (end >= 5 && eps[end - 1] != null && eps[end - 5] != null && eps[end - 5] > 0) ? round((eps[end - 1] / eps[end - 5] - 1) * 100, 1) : null,
    niTtm: sumLast(ni, 4, end),
    gross: mAt('gross_margin_pct'), operating: mAt('operating_margin_pct'), net: mAt('net_margin_pct'),
  };
}

function flowsIndex(doc) {
  const map = new Map();
  if (!doc || !Array.isArray(doc.cols) || !Array.isArray(doc.rows)) return map;
  const c = doc.cols;
  for (const r of doc.rows) {
    if (!Array.isArray(r)) continue;
    const o = {}; c.forEach((k, i) => { o[k] = r[i]; });
    if (str(o.ticker)) map.set(o.ticker.toUpperCase(), o);
  }
  return map;
}

function issuanceRead(f, priceDay) {
  if (!f) return null;
  const read = str(f.read);
  return {
    read, shYoy: num(f.sh_yoy_pct), shQoq: num(f.sh_qoq_pct), sh3y: num(f.sh_3y_cagr_pct), dilYoy: num(f.sh_dil_yoy_pct),
    buyback: num(f.buyback_ttm_usd), issued: num(f.issuance_ttm_usd), sbc: num(f.sbc_ttm_usd), div: num(f.div_ttm_usd),
    divYield: num(f.div_yield_pct), buybackYield: num(f.buyback_net_yield_pct), totalYield: num(f.total_shareholder_yield_pct),
    insiderBuy: num(f.insider_buy_usd), insiderBuyers: num(f.insider_n_buyers), insiderSell: num(f.insider_sell_usd), insiderSellers: num(f.insider_n_sellers),
    through: str(f.through), filed: str(f.filed), priceDay: str(priceDay), suspect: !!f.data_suspect,
  };
}

function offExchangeRead(smart) {
  const d = smart && smart.dark_pool;
  if (!d || num(d.off_pct) == null) return null;
  const off = num(d.off_pct), ats = num(d.ats_pct);
  return { week: str(d.wk), off: round(off, 1), ats: round(ats, 1), retail: ats != null ? round(off - ats, 1) : null, atsChg: round(num(d.ats_pct_chg), 2), ats4w: round(num(d.ats_pct_4w), 1) };
}

// Pass the engine's read through when it is about this ticker; the renderer shows it as it stands.
function compareRead(doc, t) {
  if (!doc || typeof doc !== 'object' || str(doc.t).toUpperCase() !== t || !doc.verdict) return null;
  return doc;
}

// TradingView-style symbol card (2026-12-13, from his TradingView photos): last price and day change, today's volume
// against its 30-day average, the day's range and the 52-week range, all from the daily bars.
function cardRead(bars) {
  if (!Array.isArray(bars) || bars.length < 2) return null;
  const b = bars[bars.length - 1], prev = bars[bars.length - 2];
  const last = num(b.c), pc = num(prev.c);
  if (last == null || pc == null || pc <= 0) return null;
  const yr = bars.slice(-252);
  const hi = Math.max(...yr.map(x => x.h)), lo = Math.min(...yr.map(x => x.l));
  const vols = bars.slice(-31, -1).map(x => num(x.v)).filter(v => v != null && v > 0);
  const avg30 = vols.length >= 10 ? vols.reduce((a, v) => a + v, 0) / vols.length : null;
  const vol = num(b.v);
  return {
    asOf: T.isoDay(b.t), last: round(last, 2), chg: round(last - pc, 2), chgPct: round((last / pc - 1) * 100, 2),
    day: { o: round(b.o, 2), h: round(b.h, 2), l: round(b.l, 2) },
    wk52: { hi: round(hi, 2), lo: round(lo, 2), offHigh: round((last / hi - 1) * 100, 1) },
    vol: vol != null && vol > 0 ? vol : null, avg30: avg30 != null ? Math.round(avg30) : null,
    volRatio: vol != null && vol > 0 && avg30 ? round(vol / avg30, 2) : null,
  };
}

// A fund's holdings (justhodl-etf-holdings): its largest lines, sector mix against the S&P 500, what it bought and cut
// beyond its own flows since its last file (or about a month back), and the funds it shares most with.
function fundHoldingsRead(doc, t) {
  if (!doc || str(doc.t).toUpperCase() !== t || !doc.holdings) return null;
  const cols = doc.holdings.columns || [], at = (k) => cols.indexOf(k);
  const top = (doc.holdings.rows || []).filter(r => r[at('what_the_line_is')] !== 'Cash').slice(0, 10)
    .map(r => ({ t: str(r[at('ticker')]), name: str(r[at('name')]), w: num(r[at('weight_pct')]) }));
  const tilt = (doc.tilt || []).length ? doc.tilt.map(x => ({ name: x[0], w: num(x[1]), spx: num(x[2]), diff: num(x[3]) }))
    : (doc.mix || []).map(x => ({ name: x[0], w: num(x[1]), spx: null, diff: null }));
  const mix = tilt.filter(x => x.w != null && x.w >= 0.5).sort((a, b) => b.w - a.w).slice(0, 6);
  const ch = (doc.changes && (doc.changes.last || doc.changes.m1)) || null;
  let changes = null;
  if (ch) {
    const cc = ch.columns || [], ci = (k) => cc.indexOf(k);
    const lines = (ch.lines || []).map(r => ({ t: str(r[ci('ticker')]), name: str(r[ci('name')]), usd: num(r[ci('decision_usd')]), kind: str(r[ci('kind')]) })).filter(x => x.usd != null);
    changes = { since: str(ch.since), bought: num(ch.bought_usd), sold: num(ch.sold_usd),
      adds: lines.filter(x => x.usd > 0).sort((a, b) => b.usd - a.usd).slice(0, 5), cuts: lines.filter(x => x.usd < 0).sort((a, b) => a.usd - b.usd).slice(0, 5) };
  }
  const overlap = (doc.overlap || []).slice(0, 5).map(o => ({ t: str(o[0]), name: str(o[1]), pct: num(o[2]) }));
  return { asOf: str(doc.as_of), source: str(doc.source), lines: num(doc.n_lines), top10: num(doc.top10_pct), effective: num(doc.effective_lines), top, mix, changes, overlap };
}

// Which funds hold a stock and what they did: the S&P 500 funds first, then the largest holders, and the active funds
// that bought or sold most beyond their own flows over about a month.
const SP500_FUNDS = ['SPY', 'IVV', 'VOO', 'SPYM', 'SPLG'];
function stockFundsRead(doc, t) {
  if (!doc || str(doc.t).toUpperCase() !== t || !Array.isArray(doc.rows)) return null;
  const cols = doc.columns || [], at = (k) => cols.indexOf(k);
  const rows = doc.rows.map(r => ({ t: str(r[at('fund')]), name: str(r[at('name')]), active: !!r[at('active')], w: num(r[at('weight_pct')]), val: num(r[at('value_usd')]),
    last: str(r[at('last_kind')]), lastUsd: num(r[at('last_decision_usd')]), month: num(r[at('month_decision_usd')]) }));
  const rank = (x) => { const i = SP500_FUNDS.indexOf(x.t); return i < 0 ? 99 : i; };
  const holders = rows.filter(x => x.val).sort((a, b) => rank(a) - rank(b) || b.val - a.val).slice(0, 6);
  const act = rows.filter(x => x.active && x.month);
  return { funds: num(doc.funds), val: num(doc.val), out: num(doc.out), net: num(doc.net), netM1: num(doc.net_m1), aFunds: num(doc.a_funds), aNetM1: num(doc.a_net_m1),
    aAdd: num(doc.a_added_m1), aCut: num(doc.a_cut_m1), holders,
    activeBuys: act.filter(x => x.month > 0).sort((a, b) => b.month - a.month).slice(0, 4), activeSells: act.filter(x => x.month < 0).sort((a, b) => a.month - b.month).slice(0, 4) };
}

function build(t, kind, parts) {
  const smart = parts.smart || null;
  const sec = smart && str(smart.sec), ind = smart && str(smart.ind);
  const fund = kind === 'stock' ? industryFund(sec, ind, t) : null;
  return {
    symbol: t, kind,
    card: cardRead(parts.bars),
    price: priceRead(parts.bars, parts.bench),
    industry: industryRead(fund, parts.fundBars, parts.bench, parts.fundSmart),
    fundamentals: kind === 'stock' ? fundamentalsRead(parts.fh, parts.flow, parts.bars && parts.bars.length ? parts.bars[parts.bars.length - 1].c : null) : null,
    issuance: kind === 'stock' ? issuanceRead(parts.flow, parts.flowsDay) : null,
    offExchange: offExchangeRead(smart),
    compare: kind === 'stock' ? compareRead(parts.compare, t) : null,
    profile: kind === 'stock' ? safeProfile(t, parts) : null,
    holdings: kind === 'fund' ? fundHoldingsRead(parts.holdings, t) : null,
    etfs: kind === 'stock' ? stockFundsRead(parts.etfs, t) : null,
  };
}

function safeProfile(t, parts) {
  try {
    return profileFrom({ t, cmp: compareRead(parts.compare, t) || (parts.compare && str(parts.compare.t).toUpperCase() === t ? parts.compare : null),
      issuance: issuanceRead(parts.flow, parts.flowsDay), bars: parts.monthly, odds: parts.odds, calendar: parts.calendar });
  } catch (e) { return null; }
}

class StockRead {
  constructor({ fetchDoc, fetchJson, proxy, onChange, log, now }) {
    this.fetchDoc = fetchDoc;
    this.fetchJson = fetchJson;
    this.proxy = proxy;
    this.onChange = onChange || (() => {});
    this.log = log || (() => {});
    this.now = now || (() => Date.now());
    this.bars = new Map();     // sym -> { at, bars }
    this.docs = new Map();     // path -> { at, doc }
    this.flows = null;         // { at, map, day }
    this.current = null;
    this.want = '';
  }
  state() { return this.current; }
  async barsFor(sym) {
    const hit = this.bars.get(sym);
    if (hit && this.now() - hit.at < CACHE_MS) return hit.bars;
    const doc = await this.fetchJson(`${this.proxy}/yf-ohlc?symbol=${encodeURIComponent(sym)}&range=2y&interval=1d`);
    const bars = T.barsOf(doc);
    if (bars.length || !hit) this.bars.set(sym, { at: this.now(), bars });
    if (this.bars.size > 40) this.bars.delete(this.bars.keys().next().value);
    return (this.bars.get(sym) || {}).bars || [];
  }
  async monthlyFor(sym) {
    const key = sym + '|1mo';
    const hit = this.bars.get(key);
    if (hit && this.now() - hit.at < CACHE_MS) return hit.bars;
    const doc = await this.fetchJson(`${this.proxy}/yf-ohlc?symbol=${encodeURIComponent(sym)}&range=max&interval=1mo`);
    const bars = T.barsOf(doc);
    if (bars.length || !hit) this.bars.set(key, { at: this.now(), bars });
    return (this.bars.get(key) || {}).bars || [];
  }
  async doc(p) {
    const hit = this.docs.get(p);
    if (hit && this.now() - hit.at < CACHE_MS) return hit.doc;
    const doc = await this.fetchDoc(p);
    this.docs.set(p, { at: this.now(), doc });
    if (this.docs.size > 80) this.docs.delete(this.docs.keys().next().value);
    return doc;
  }
  async flowsMap() {
    if (this.flows && this.now() - this.flows.at < FLOWS_MS) return this.flows;
    const doc = await this.fetchDoc(FLOWS_DOC);
    if (doc || !this.flows) this.flows = { at: this.now(), map: flowsIndex(doc), day: doc && str(doc.price_day) };
    return this.flows;
  }
  // The chart's symbol: plain stock and fund tickers only (a market such as gold or bitcoin has its own read).
  async show(sym) {
    const raw = String(sym || '').trim().toUpperCase();
    const t = assetKey(raw) ? '' : briefSymbol(raw);
    const want = t;
    this.want = want;
    if (!t) { if (this.current) { this.current = null; this.onChange(null); } return null; }
    const [bars, bench, smart] = await Promise.all([this.barsFor(t), this.barsFor(BENCH), this.doc(SMART_DOC(t))]);
    if (this.want !== want) return null;
    const kind = smart && smart.kind === 'etf' ? 'fund' : 'stock';
    const parts = { bars, bench: t === BENCH ? bars : bench, smart };
    if (kind === 'stock') {
      const fund = industryFund(smart && smart.sec, smart && smart.ind, t);
      const [fh, flows, fundBars, fundSmart, compare, monthly, odds, calendar] = await Promise.all([
        this.doc(FH_DOC(t)), this.flowsMap(),
        fund ? this.barsFor(fund.t) : null, fund ? this.doc(SMART_DOC(fund.t)) : null,
        this.doc(COMPARE_DOC(t)), this.monthlyFor(t).catch(() => []), this.doc(ODDS_DOC).catch(() => null), this.doc(ODDS_CAL).catch(() => null),
      ]);
      Object.assign(parts, { fh, flow: flows.map.get(t) || null, flowsDay: flows.day, fundBars, fundSmart, compare, monthly, odds, calendar });
      parts.etfs = await this.doc(HOLD_STOCK_DOC(t)).catch(() => null);
    } else {
      parts.holdings = await this.doc(HOLD_FUND_DOC(t)).catch(() => null);
    }
    if (this.want !== want) return null;
    const next = build(t, kind, parts);
    if (!next.price && !next.industry && !next.fundamentals && !next.issuance && !next.offExchange && !next.compare && !next.profile && !next.holdings && !next.etfs) { this.current = { symbol: t, kind, empty: true }; this.onChange(this.current); return this.current; }
    this.current = next;
    this.onChange(next);
    return next;
  }
  refresh() {
    if (!this.want) return Promise.resolve(null);
    const t = this.want;
    this.bars.clear(); this.docs.clear(); this.flows = null;
    return this.show(t);
  }
}

module.exports = { fundHoldingsRead, stockFundsRead, HOLD_FUND_DOC, HOLD_STOCK_DOC, cardRead, StockRead, build, priceRead, industryRead, industryFund, fundamentalsRead, issuanceRead, offExchangeRead, compareRead, flowsIndex, relative, cellVal, INDUSTRY_ETF, SECTOR_ETF, FLOWS_DOC, FH_DOC, COMPARE_DOC, ODDS_DOC, ODDS_CAL };
