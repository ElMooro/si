'use strict';
// The top of Watch: the S&P 500's trend, its change over a day, week, month, quarter and year, and early signs
// that its trend may be turning; the US 10-year yield and the dollar index over the same spans; and a market
// fear and greed reading made from five market inputs. Daily bars come from the site's data proxy (Yahoo
// Finance and the site's own price bank), the same source chart.html draws from. The arithmetic is in
// src/shared/technicals.js; nothing is estimated or filled in, and a reading without enough bars is left out.

const T = require('../shared/technicals');

const REFRESH_MS = 15 * 60 * 1000;
// key -> [proxy symbol, the symbol chart.html opens]
const SERIES = {
  spx: ['^GSPC', 'SPX'],
  us10y: ['^TNX', 'US10Y'],
  dxy: ['DX-Y.NYB', 'DXY'],
  vix: ['^VIX', 'VIX'],
  spy: ['SPY', 'SPY'],
  tlt: ['TLT', 'TLT'],
  hyg: ['HYG', 'HYG'],
  ief: ['IEF', 'IEF'],
  us30y: ['^TYX', 'US30Y'],
};
// Treasury rates the proxy serves from FRED (Khalid, 2026-12-13: "under us10y add us30y, above it add us01 month,
// us02 y, 4 week treasury market secondary market rate"). FRED prints them the next business day.
// key -> [FRED id, the symbol chart.html opens, name]
const FRED_RATES = {
  us1m: ['DGS1MO', 'FRED:DGS1MO', 'US 1-month'],
  us4w: ['DTB4WK', 'FRED:DTB4WK', '4-week bill (secondary market)'],
  us2y: ['DGS2', 'US02Y', 'US 2-year'],
  // Khalid, 2026-12-13: "add junk bonds yield under us30y". ICE BofA US High Yield effective yield.
  hy: ['BAMLH0A0HYM2EY', 'FRED:BAMLH0A0HYM2EY', 'Junk bond yield'],
};
// Khalid, 2026-12-13: "in fed balance sheet it should display change from a year ago in percentage and in Billions and
// whether it accelerating in either direction or stagnation also you should add sofr overnight and watch for huge spike".
// key -> FRED id. WALCL is weekly in $ millions; SOFR (New York Fed) daily since April 2018; DFEDTARU / DFEDTARL the
// top and bottom of the Fed's target range, so a jump that is only a rate decision is not called a spike.
// Khalid, 2026-12-14: total borrowing from the Fed going exponential came with past crises: WLCFLL is every loan on the
// Fed's books (discount window, the 2023 bank term funding program, the 2008 programs), weekly in $ millions since 2002.
const FRED_PLUMBING = { walcl: 'WALCL', sofr: 'SOFR', fedTop: 'DFEDTARU', fedBottom: 'DFEDTARL', fedLoans: 'WLCFLL' };
const DAY_MS = 86400000;
function valueOn(bars, t) { let v = null; for (const b of bars) { if (b.t <= t) v = b.c; else break; } return v; }

// The Fed's balance sheet: level, change from a year ago in % and $ billions, and whether the change is speeding up or
// slowing in either direction (the last 13 weeks against the 13 weeks before, both at an annual pace).
function fedBalance(bars) {
  if (!bars || bars.length < 60) return null;
  const last = bars[bars.length - 1];
  const yago = valueOn(bars, last.t - 364 * DAY_MS), q1 = valueOn(bars, last.t - 91 * DAY_MS), q2 = valueOn(bars, last.t - 182 * DAY_MS);
  if (yago == null || q1 == null || q2 == null) return null;
  const yoyB = Math.round((last.c - yago) / 1000), yoyPct = Math.round((last.c / yago - 1) * 1000) / 10;
  const now13 = (last.c / q1 - 1) * 400, prev13 = (q1 / q2 - 1) * 400;   // % a year
  let pace;
  const flat = (x) => Math.abs(x) < 1;
  if (flat(now13) && flat(prev13)) pace = 'flat';
  else if (flat(now13)) pace = 'stalling';
  else if (now13 < 0) pace = prev13 < 0 ? (now13 < prev13 - 1 ? 'shrinking faster' : now13 > prev13 + 1 ? 'shrinking slower' : 'shrinking at a steady pace') : 'turned to shrinking';
  else pace = prev13 > 0 ? (now13 > prev13 + 1 ? 'growing faster' : now13 < prev13 - 1 ? 'growing slower' : 'growing at a steady pace') : 'turned to growing';
  return {
    name: 'Fed balance sheet', chart: 'FRED:WALCL', last: Math.round(last.c / 1000), asOf: T.isoDay(last.t),
    yoyB, yoyPct, pace, pace13: Math.round(now13 * 10) / 10, pacePrev13: Math.round(prev13 * 10) / 10,
    chg: T.periodChanges(bars, 'pct'), source: 'Federal Reserve H.4.1 total assets (FRED WALCL), weekly',
  };
}

// Banks' borrowing from the Fed. Same rule as the alarm board (justhodl-alarm-board ab_core LEND_RULES / LEND_BIG):
// the 13-week multiple, with $5 billion added to both ends so a rise from almost nothing is not a "tripling", and the
// dollar rise must both clear the bar. Flash 1 WATCH .. 4 CRISIS.
const LEND_RULES = [['CRISIS', 8, 50], ['STRESSED', 4, 25], ['ELEVATED', 2, 10], ['WATCH', 1.5, 5]];
const LEND_BIG = [['CRISIS', 1.5, 200], ['STRESSED', 1.5, 100]];
const LEND_ORDER = ['CALM', 'WATCH', 'ELEVATED', 'STRESSED', 'CRISIS'];
const LEND_EPISODES = [['2007-08-01', '2007-10-31', 'Aug 2007'], ['2008-09-01', '2008-12-31', 'Lehman 2008'],
  ['2019-09-01', '2019-10-31', 'Sep 2019 repo squeeze'], ['2020-03-01', '2020-05-31', 'March 2020'], ['2023-03-01', '2023-05-31', 'March 2023 bank failures']];
function lendingBand(mult, rise) {
  for (const [band, m, r] of LEND_RULES) {
    if (mult >= m && rise >= r) {
      for (const [b2, m2, r2] of LEND_BIG) if (LEND_ORDER.indexOf(b2) > LEND_ORDER.indexOf(band) && mult >= m2 && rise >= r2) return b2;
      return band;
    }
  }
  return 'CALM';
}
function fedLending(bars) {
  if (!bars || bars.length < 30) return null;
  const n = bars.length, last = bars[n - 1], back = bars[n - 14];
  const now = last.c / 1000, before = back.c / 1000;
  const mult = (now + 5) / (before + 5), rise = now - before;
  const band = lendingBand(mult, rise), flash = LEND_ORDER.indexOf(band);
  const episodes = LEND_EPISODES.map(([a, b, name]) => {
    let top = null;
    for (const x of bars) { const d = T.isoDay(x.t); if (d >= a && d <= b && (!top || x.c > top.c)) top = x; }
    return top ? { name, day: T.isoDay(top.t), bn: Math.round(top.c / 100) / 10 } : null;
  }).filter(Boolean);
  const r1 = (v) => Math.round(v * 10) / 10;
  const sgn = (v) => (v >= 0 ? '+' : '−') + Math.abs(r1(v)).toFixed(1);
  const why = `$${r1(now).toFixed(1)} billion, ${sgn(rise)} billion in 13 weeks (${r1(mult).toFixed(1)}x): ` +
    (flash >= 2 ? 'an exponential rise' : flash === 1 ? 'rising fast' : 'no exponential rise');
  return { name: "Banks' Fed borrowing", chart: 'FRED:WLCFLL', last: r1(now), asOf: T.isoDay(last.t), mult: Math.round(mult * 100) / 100, rise: r1(rise),
    band, flash, why, episodes, source: 'Federal Reserve H.4.1 loans (FRED WLCFLL), weekly' };
}

// Named squeezes, so a spike can be set against the day it looks like. Dates as the New York Fed printed SOFR.
function squeezeName(day) {
  const d = String(day);
  if (d >= '2019-09-16' && d <= '2019-09-20') return 'September 2019 repo squeeze (SOFR to 5.25%; the Fed restarted overnight repo operations)';
  if (d >= '2020-03-09' && d <= '2020-03-31') return 'March 2020 dash for cash';
  const md = d.slice(5);
  if (md >= '12-28' || md <= '01-03') return 'year-end balance sheet squeeze (' + (md >= '12-28' ? d.slice(0, 4) : String(+d.slice(0, 4) - 1)) + ')';
  if (/^(03|06|09)-(2[8-9]|30|31)$|^(04|07|10)-0[1-2]$/.test(md)) return 'quarter-end squeeze';
  if (/-(1[4-6])$/.test(md) || /^(04|10)-1[5-8]$/.test(md)) return 'mid-month tax and Treasury settlement day';
  return 'month-end funding pressure';
}
// SOFR overnight: today's rate, its jump from the day before, and how far it sits above the top of the Fed's target
// range. It flashes when it jumps 15 bp or more in a day with the Fed's range unchanged, or prints 5 bp or more above
// the top of the range; faster at 15, 30 and 100 bp. Past days are ranked by the same gap since April 2018.
function sofrRead(sofr, top, bottom) {
  if (!sofr || sofr.length < 30) return null;
  const last = sofr[sofr.length - 1], prev = sofr[sofr.length - 2];
  const gapOf = (b) => { const tp = valueOn(top, b.t); return tp == null ? null : Math.round((b.c - tp) * 100); };
  const jumpOf = (i) => { if (i < 1) return null; const a = sofr[i - 1], b = sofr[i]; const t0 = valueOn(top, a.t), t1 = valueOn(top, b.t); const fedMove = t0 != null && t1 != null ? (t1 - t0) * 100 : 0; return Math.round((b.c - a.c) * 100 - fedMove); };
  const gap = gapOf(last), jump = jumpOf(sofr.length - 1);
  const dayBp = Math.round((last.c - prev.c) * 100);
  const pct = prev.c > 0 ? Math.round((last.c / prev.c - 1) * 1000) / 10 : null;
  // Past spikes: the biggest day jumps beyond any Fed move, one per episode (10 days apart), largest first.
  const past = [];
  for (let i = 1; i < sofr.length - 1; i++) { const j = jumpOf(i); if (j != null && j >= 15) past.push({ day: T.isoDay(sofr[i].t), jump: j, rate: sofr[i].c, from: sofr[i - 1].c, gap: gapOf(sofr[i]) }); }
  past.sort((a, b) => b.jump - a.jump);
  const episodes = [];
  for (const p of past) { if (episodes.every(e => Math.abs(Date.parse(e.day) - Date.parse(p.day)) > 10 * DAY_MS)) episodes.push({ ...p, name: squeezeName(p.day), pct: p.from > 0 ? Math.round((p.rate / p.from - 1) * 1000) / 10 : null }); if (episodes.length >= 5) break; }
  const hot = Math.max(jump == null ? 0 : jump, gap == null ? -999 : gap + 10);   // 5 bp over the top counts like a 15 bp jump
  const flash = hot >= 110 ? 4 : hot >= 40 ? 3 : hot >= 25 ? 2 : hot >= 15 ? 1 : 0;
  const biggerThan = jump != null ? past.filter(p => p.jump < jump).length : null;
  let why;
  if (flash) {
    const like = episodes.find(e => jump != null && e.jump <= jump * 1.6 && e.jump >= jump * 0.4) || episodes[0];
    why = `SOFR ${last.c.toFixed(2)}%, ${jump >= 0 ? 'up' : 'down'} ${Math.abs(jump)} bp in a day beyond any Fed move (${pct != null ? (pct > 0 ? '+' : '') + pct + '%' : ''})` +
      (gap != null ? `, ${gap >= 0 ? gap + ' bp above' : -gap + ' bp below'} the top of the Fed's range` : '') + '. ' +
      (like ? `Closest past spike: ${like.day}, ${like.name}: SOFR ${like.from.toFixed(2)}% to ${like.rate.toFixed(2)}% (+${like.jump} bp). ` : '') +
      'A spike means banks and dealers are short of cash for a day: money markets are jammed until it eases.';
  } else {
    const big = episodes[0];
    why = `SOFR ${last.c.toFixed(2)}%` + (gap != null ? `, ${gap >= 0 ? gap + ' bp above' : -gap + ' bp below'} the top of the Fed's range` : '') +
      `; no spike. ` + (big ? `Largest since 2018: ${big.day}, ${big.name}, +${big.jump} bp in a day (+${big.pct}%).` : '');
  }
  return {
    name: 'SOFR overnight', chart: 'FRED:SOFR', last: last.c, asOf: T.isoDay(last.t), dayBp, jump, pct, gap,
    flash, why, episodes, biggerThan, of: past.length,
    range: [valueOn(bottom, last.t), valueOn(top, last.t)],
    chg: T.periodChanges(sofr, 'bp'), source: 'New York Fed SOFR via FRED; Fed target range via FRED',
  };
}

// Khalid, 2026-12-13: "add Sp500 yield above us10 y. If any of treasury yield match sp500 yield the sp500 yield
// should start flashing". The S&P 500 yield used is its earnings yield (earnings over price, 100 / P/E), the one
// that is set against Treasury yields; its dividend yield sits near 1% and is under every Treasury yield. The P/E
// is the S&P 500's own, worked out each day by the stock compare engine from its members' latest reported earnings
// (total market value over total earnings).
const TREASURY_KEYS = ['us1m', 'us4w', 'us2y', 'us10y', 'us30y'];
function spxYield(compareDoc, rates) {
  const agg = compareDoc && compareDoc.sp500 && compareDoc.sp500.agg;
  const pe = agg && +agg.pe;
  if (!pe || !isFinite(pe) || pe <= 0) return null;
  const ey = Math.round(10000 / pe) / 100;
  const at = [];
  TREASURY_KEYS.forEach(k => { const r = rates[k]; if (r && r.last != null && r.last >= ey) at.push({ key: k, name: r.name, last: r.last, over: Math.round((r.last - ey) * 100) }); });
  let closest = null;
  TREASURY_KEYS.forEach(k => { const r = rates[k]; if (r && r.last != null && (!closest || Math.abs(r.last - ey) < Math.abs(closest.last - ey))) closest = { key: k, name: r.name, last: r.last }; });
  return {
    name: 'S&P 500 yield', chart: 'SPX', last: ey, pe: pe, asOf: agg.as_of || compareDoc.as_of || null,
    kind: 'earnings yield', flash: at.length > 0, matched: at,
    gap: closest ? Math.round((ey - closest.last) * 100) : null, closest: closest,
    source: 'S&P 500 earnings over price (P/E ' + pe.toFixed(1) + '), from its members\' latest reported earnings',
  };
}
// The proxy's FRED reply ({obs: [[date, value], ...]}) -> bars
function fredBars(doc) {
  const obs = doc && Array.isArray(doc.obs) ? doc.obs : [];
  return T.barsOf(obs.filter(o => Array.isArray(o) && o[1] != null && isFinite(+o[1]) && +o[1] > 0).map(o => ({ time: String(o[0]).slice(0, 10), close: +o[1] })));
}

function lastOf(bars) { return bars.length ? bars[bars.length - 1] : null; }

// bars: { key: [{t,o,h,l,c,v}] } -> what Watch shows
function buildMarkets(bars, now) {
  const b = (k) => (Array.isArray(bars[k]) ? bars[k] : []);
  const out = { at: now, spx: null, us10y: null, dxy: null, fg: null, rates: {} };
  const spx = b('spx');
  if (spx.length >= 2) {
    const last = lastOf(spx);
    out.spx = {
      chart: SERIES.spx[1], last: last.c, asOf: T.isoDay(last.t),
      chg: T.periodChanges(spx, 'pct'),
      trend: T.trend(spx), cross: T.lastCross(spx), signs: T.reversalSigns(spx),
    };
  }
  let tnx = b('us10y');
  // Yahoo once quoted ^TNX as ten times the yield; read it as a yield in percent either way.
  if (tnx.length && lastOf(tnx).c > 20) tnx = tnx.map(x => ({ ...x, o: x.o / 10, h: x.h / 10, l: x.l / 10, c: x.c / 10 }));
  if (tnx.length >= 2) out.us10y = { chart: SERIES.us10y[1], last: lastOf(tnx).c, asOf: T.isoDay(lastOf(tnx).t), chg: T.periodChanges(tnx, 'bp'), trend: T.trend(tnx) };
  let tyx = b('us30y');
  if (tyx.length && lastOf(tyx).c > 20) tyx = tyx.map(x => ({ ...x, o: x.o / 10, h: x.h / 10, l: x.l / 10, c: x.c / 10 }));
  if (tyx.length >= 2) out.rates.us30y = { name: 'US 30-year', chart: SERIES.us30y[1], last: lastOf(tyx).c, asOf: T.isoDay(lastOf(tyx).t), chg: T.periodChanges(tyx, 'bp'), trend: T.trend(tyx) };
  Object.keys(FRED_RATES).forEach(k => {
    const x = b(k);
    if (x.length >= 2) out.rates[k] = { name: FRED_RATES[k][2], chart: FRED_RATES[k][1], last: lastOf(x).c, asOf: T.isoDay(lastOf(x).t), chg: T.periodChanges(x, 'bp'), trend: T.trend(x), source: 'FRED ' + FRED_RATES[k][0] };
  });
  out.fedBalance = fedBalance(b('walcl'));
  out.sofr = sofrRead(b('sofr'), b('fedTop'), b('fedBottom'));
  out.fedLending = fedLending(b('fedLoans'));
  if (out.rates.hy) out.rates.hy.source = 'ICE BofA US High Yield index, effective yield, via FRED';
  const all = { ...out.rates, us10y: out.us10y ? { ...out.us10y, name: 'US 10-year' } : null };
  out.spxYield = spxYield(bars.compare, all);
  const dxy = b('dxy');
  if (dxy.length >= 2) out.dxy = { chart: SERIES.dxy[1], last: lastOf(dxy).c, asOf: T.isoDay(lastOf(dxy).t), chg: T.periodChanges(dxy, 'pct'), trend: T.trend(dxy) };
  out.fg = T.fearGreed({ spx, vix: b('vix'), spy: b('spy'), tlt: b('tlt'), hyg: b('hyg'), ief: b('ief') });
  return out;
}

class MarketPulse {
  constructor({ fetchJson, fetchDoc, proxy, onChange, log, now, retryMs }) {
    this.fetchJson = fetchJson;
    this.fetchDoc = fetchDoc || null;
    this.proxy = proxy;
    this.onChange = onChange || (() => {});
    this.log = log || (() => {});
    this.now = now || (() => Date.now());
    this.current = null;
    this.timer = null;
    this.busy = null;
    this.retryMs = retryMs == null ? 3000 : retryMs;
    this.lastBars = {};   // key -> last good bars, so one failed fetch does not drop a Watch row until the next refresh
  }
  state() { return this.current; }
  // One series: a second try after a short wait when the first comes back empty or fails (the Dec 18 Windows test
  // lost the Fed balance sheet row to one failed WALCL fetch), then the last good bars. fresh counts real answers.
  async _get(k, url, parse, fresh) {
    for (let i = 0; i < 2; i++) {
      try {
        const v = parse(await this.fetchJson(url));
        if (v && v.length) { this.lastBars[k] = v; fresh.n++; return v; }
      } catch (e) { /* tried again below */ }
      if (i === 0 && this.retryMs > 0) await new Promise(r => setTimeout(r, this.retryMs));
    }
    return this.lastBars[k] || [];
  }
  start() { this.refresh().catch(() => {}); this.timer = setInterval(() => this.refresh().catch(() => {}), REFRESH_MS); }
  stop() { if (this.timer) clearInterval(this.timer); this.timer = null; }
  url(sym) {
    const plain = /^[A-Z]{1,5}$/.test(sym);
    return `${this.proxy}/yf-ohlc?symbol=${encodeURIComponent(sym)}&range=2y&interval=1d${plain ? '' : '&nowarehouse=1'}`;
  }
  refresh() {
    if (this.busy) return this.busy;
    this.busy = this._refresh().finally(() => { this.busy = null; });
    return this.busy;
  }
  async _refresh() {
    const bars = {}, fresh = { n: 0 };
    const fred = (id) => `${this.proxy}/series?id=${encodeURIComponent('fred:' + id)}`;
    await Promise.all(Object.keys(SERIES).map(async k => { bars[k] = await this._get(k, this.url(SERIES[k][0]), (d) => T.barsOf(d), fresh); }));
    await Promise.all(Object.keys(FRED_RATES).map(async k => { bars[k] = await this._get(k, fred(FRED_RATES[k][0]), fredBars, fresh); }));
    await Promise.all(Object.keys(FRED_PLUMBING).map(async k => { bars[k] = await this._get(k, fred(FRED_PLUMBING[k]), fredBars, fresh); }));
    if (this.fetchDoc) { try { bars.compare = await this.fetchDoc('data/stock-compare.json'); } catch (e) { bars.compare = null; } }
    const missing = Object.keys(bars).filter(k => k !== 'compare' && !bars[k].length);
    if (missing.length) this.log('markets: no bars for ' + missing.join(', '));
    if (!fresh.n || (!bars.spx.length && !bars.us10y.length && !bars.dxy.length)) return this.current;
    const next = buildMarkets(bars, this.now());
    this.current = next;
    this.onChange(next);
    return next;
  }
}

module.exports = { MarketPulse, buildMarkets, SERIES, FRED_RATES, FRED_PLUMBING, fredBars, spxYield, TREASURY_KEYS, fedBalance, sofrRead, squeezeName, fedLending, lendingBand };
