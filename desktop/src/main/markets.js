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
};

function lastOf(bars) { return bars.length ? bars[bars.length - 1] : null; }

// bars: { key: [{t,o,h,l,c,v}] } -> what Watch shows
function buildMarkets(bars, now) {
  const b = (k) => bars[k] || [];
  const out = { at: now, spx: null, us10y: null, dxy: null, fg: null };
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
  const dxy = b('dxy');
  if (dxy.length >= 2) out.dxy = { chart: SERIES.dxy[1], last: lastOf(dxy).c, asOf: T.isoDay(lastOf(dxy).t), chg: T.periodChanges(dxy, 'pct'), trend: T.trend(dxy) };
  out.fg = T.fearGreed({ spx, vix: b('vix'), spy: b('spy'), tlt: b('tlt'), hyg: b('hyg'), ief: b('ief') });
  return out;
}

class MarketPulse {
  constructor({ fetchJson, proxy, onChange, log, now }) {
    this.fetchJson = fetchJson;
    this.proxy = proxy;
    this.onChange = onChange || (() => {});
    this.log = log || (() => {});
    this.now = now || (() => Date.now());
    this.current = null;
    this.timer = null;
    this.busy = null;
  }
  state() { return this.current; }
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
    const bars = {};
    await Promise.all(Object.keys(SERIES).map(async k => {
      try { bars[k] = T.barsOf(await this.fetchJson(this.url(SERIES[k][0]))); } catch (e) { bars[k] = []; }
    }));
    const missing = Object.keys(bars).filter(k => !bars[k].length);
    if (missing.length) this.log('markets: no bars for ' + missing.join(', '));
    if (!bars.spx.length && !bars.us10y.length && !bars.dxy.length) return this.current;
    const next = buildMarkets(bars, this.now());
    this.current = next;
    this.onChange(next);
    return next;
  }
}

module.exports = { MarketPulse, buildMarkets, SERIES };
