'use strict';
// Price alerts that keep working in the background: the app checks prices itself every minute, for every
// symbol, whether or not a chart tab is open, and shows a Windows toast when a price crosses its level.
// Alerts come from two places: ones made in the app (sidebar, search box) and the alerts saved in
// chart.html (its Alert button, right-click "Alert at"), which the app reads from the chart page.
// Prices come from the site's own data proxy: the live quote for US stocks and funds, Yahoo's latest
// daily bar for indices, futures, currencies and crypto. Everything above the class is pure (unit tested).

const CHART_KEY = 'jh-chart-alerts';          // where chart.html keeps its alerts (localStorage)
const MAX_ALERTS = 100;
const CHECK_MS = 60 * 1000;

// chart.html's short names and how Yahoo spells them (the same aliases the chart uses).
const YAHOO_ALIAS = {
  SPX: '^GSPC', SPX500: '^GSPC', NDX: '^NDX', COMP: '^IXIC', IXIC: '^IXIC', DJI: '^DJI', DJIA: '^DJI', RUT: '^RUT',
  VIX: '^VIX', US10Y: '^TNX', TNX: '^TNX', US30Y: '^TYX', US5Y: '^FVX', DXY: 'DX-Y.NYB',
  GOLD: 'GC=F', XAUUSD: 'GC=F', SILVER: 'SI=F', XAGUSD: 'SI=F', USOIL: 'CL=F', WTI: 'CL=F', UKOIL: 'BZ=F', BRENT: 'BZ=F',
  NATGAS: 'NG=F', COPPER: 'HG=F', BTCUSD: 'BTC-USD', ETHUSD: 'ETH-USD', EURUSD: 'EURUSD=X', USDJPY: 'JPY=X', GBPUSD: 'GBPUSD=X',
};
const VENUES = /^(NASDAQ|NYSE|AMEX|ARCA|BATS|CBOE|NYSEARCA|OTC):/;

const num = (v) => (typeof v === 'number' && isFinite(v) ? v : (typeof v === 'string' && v.trim() !== '' && isFinite(+v) ? +v : null));

function cleanSym(s) {
  const t = String(s == null ? '' : s).trim().toUpperCase();
  return /^[A-Z0-9^][A-Z0-9_.:=!^\-/]{0,31}$/.test(t) ? t : '';
}

// Where the app reads a symbol's price: { kind: 'quote', id } (live US quote) or { kind: 'yahoo', id }, or null.
function priceSource(sym) {
  let s = cleanSym(sym);
  if (!s) return null;
  s = s.replace(VENUES, '');
  if (YAHOO_ALIAS[s]) return { kind: 'yahoo', id: YAHOO_ALIAS[s] };
  const cx = s.match(/^([A-Z0-9]{2,10})(USDT|USDC|BUSD)$/);
  if (cx) return { kind: 'yahoo', id: cx[1] + '-USD' };
  if (/^\^[A-Z0-9.]{1,10}$/.test(s) || /^[A-Z0-9]{1,10}(=F|=X)$/.test(s) || /^[A-Z0-9]{2,10}-USD$/.test(s)) return { kind: 'yahoo', id: s };
  if (/^[A-Z]{1,5}([.\-][A-Z]{1,2})?$/.test(s)) return { kind: 'quote', id: s.replace('-', '.') };
  return null;   // economic series, ratios, spreads: no live price to watch
}

function fmtPx(v) {
  if (v == null || !isFinite(v)) return '';
  const a = Math.abs(v);
  const d = a >= 1000 ? 2 : a >= 1 ? 2 : a >= 0.01 ? 4 : 6;
  return v.toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
}

// What an alert says, in plain words.
function describe(a) {
  const lvl = fmtPx(a.price);
  if (a.fired) return `${a.sym} ${a.dir === 'below' ? 'fell below' : 'rose above'} ${lvl}`;
  if (a.dir === 'above') return `${a.sym} rises above ${lvl}`;
  if (a.dir === 'below') return `${a.sym} falls below ${lvl}`;
  return `${a.sym} crosses ${lvl}`;
}

let seq = 0;
const newId = (now) => 'a' + now.toString(36) + (seq++).toString(36);

// A new alert made in the app. dir may be empty: the first price the app reads decides it.
function makeAlert({ sym, price, dir }, now) {
  const s = cleanSym(sym), p = num(price);
  if (!s || p == null || p <= 0) return null;
  return { id: newId(now), sym: s, price: p, dir: dir === 'above' || dir === 'below' ? dir : null, from: 'app', created: now, fired: false };
}

// Brings chart.html's saved alerts into the app's list. chartList is what the chart has saved (null when
// no chart page could be read: the chart's alerts the app already knows are then kept as they are).
// An alert the chart deleted leaves the list unless it has already been hit; one the chart marked as hit
// is marked here too, without a toast (the chart showed its own).
function mergeChart(list, chartList) {
  if (!Array.isArray(chartList)) return list;
  const byChart = new Map();
  for (const c of chartList) {
    if (!c || typeof c !== 'object') continue;
    const id = String(c.id || ''), s = cleanSym(c.sym), p = num(c.price);
    if (!id || !s || p == null || p <= 0) continue;
    byChart.set(id, { id, sym: s, price: p, fired: !!c.fired, created: num(c.created) || null });
  }
  const out = [];
  const known = new Set();
  for (const a of list) {
    if (a.from !== 'chart') { out.push(a); continue; }
    const c = byChart.get(a.chartId);
    if (!c) { if (a.fired) out.push(a); continue; }
    known.add(a.chartId);
    if (c.fired && !a.fired) out.push({ ...a, fired: true, firedBy: 'chart', firedAt: a.firedAt || null });
    else out.push({ ...a, sym: c.sym, price: c.price });
  }
  for (const c of byChart.values()) {
    if (known.has(c.id) || c.fired) continue;
    out.push({ id: 'c-' + c.id, chartId: c.id, sym: c.sym, price: c.price, dir: null, from: 'chart', created: c.created || Date.now(), fired: false });
  }
  return out.slice(-MAX_ALERTS);
}

// One price for one alert: decides an open direction, and says whether the level has been reached.
function evaluate(a, px, now) {
  if (a.fired || px == null || !isFinite(px)) return { alert: a, hit: false };
  let dir = a.dir;
  if (!dir) {
    if (px === a.price) return { alert: { ...a, dir: 'above', fired: true, firedAt: now, firedPx: px }, hit: true };
    dir = px < a.price ? 'above' : 'below';
    return { alert: { ...a, dir, last: px, lastAt: now }, hit: false };
  }
  const hit = dir === 'above' ? px >= a.price : px <= a.price;
  if (hit) return { alert: { ...a, fired: true, firedAt: now, firedPx: px, last: px, lastAt: now }, hit: true };
  return { alert: { ...a, last: px, lastAt: now }, hit: false };
}

// How far the price is from the level, as a percent of the price (positive = still to go).
function distance(a, px) {
  if (px == null || !px) return null;
  const d = (a.price - px) / px * 100;
  return a.dir === 'below' ? -d : d;
}

// The quote request and the Yahoo requests one check needs (each symbol once).
function plan(list) {
  const quotes = new Set(), yahoo = new Set(), bad = new Set();
  for (const a of list) {
    if (a.fired) continue;
    const src = priceSource(a.sym);
    if (!src) { bad.add(a.sym); continue; }
    (src.kind === 'quote' ? quotes : yahoo).add(src.id);
  }
  return { quotes: [...quotes].slice(0, 60), yahoo: [...yahoo].slice(0, 30), unsupported: [...bad] };
}

// Reads the proxy's answers into { sourceId: price }.
function pricesFromQuotes(doc) {
  const out = {};
  const t = doc && doc.tickers;
  if (t && typeof t === 'object') for (const k of Object.keys(t)) { const p = num(t[k] && t[k].price); if (p != null && p > 0) out[k.toUpperCase()] = p; }
  return out;
}
function priceFromBars(doc) {
  const bars = doc && Array.isArray(doc.bars) ? doc.bars : [];
  for (let i = bars.length - 1; i >= 0; i--) { const c = num(bars[i] && bars[i].close); if (c != null && c > 0) return c; }
  return null;
}

class PriceAlerts {
  constructor({ store, fetchJson, proxy, readChart, writeChart, liveSymbols, notify, onChange, log, now }) {
    this.store = store;
    this.fetchJson = fetchJson;          // (url) => Promise<object|null>
    this.proxy = proxy;
    this.readChart = readChart || (async () => null);   // () => Promise<array|null> (chart.html's saved alerts)
    this.writeChart = writeChart || (async () => {});   // (fn) => Promise: changes the chart's saved alerts
    // Symbols an open chart page is showing: the page checks its own alerts for that symbol and toasts
    // itself, so the app leaves those to it (no double toast).
    this.liveSymbols = liveSymbols || (() => []);
    this.notify = notify || (() => {});
    this.onChange = onChange || (() => {});
    this.log = log || (() => {});
    this.now = now || (() => Date.now());
    this.prices = {};                    // sym -> { px, at }
    this.at = null;
    this.unsupported = [];
    this.timer = null;
    this.busy = null;
  }
  list() { return Array.isArray(this.store.get('priceAlerts')) ? this.store.get('priceAlerts') : []; }
  save(list) { this.store.set('priceAlerts', list.slice(-MAX_ALERTS)); this.emit(); }
  state() {
    return {
      alerts: this.list().map(a => ({ ...a, text: describe(a), px: this.prices[a.sym] ? this.prices[a.sym].px : null, away: this.prices[a.sym] ? distance(a, this.prices[a.sym].px) : null, watchable: !!priceSource(a.sym) })),
      at: this.at, unsupported: this.unsupported,
    };
  }
  emit() { this.onChange(this.state()); }
  add(input) {
    const a = makeAlert(input, this.now());
    if (!a) return null;
    this.save([...this.list(), a]);
    this.log(`price alert added: ${describe(a)}`);
    this.check().catch(() => {});
    return a;
  }
  async remove(id) {
    const list = this.list();
    const a = list.find(x => x.id === id);
    if (!a) return false;
    this.save(list.filter(x => x.id !== id));
    if (a.from === 'chart') await this.writeChart(arr => arr.filter(c => String(c && c.id) !== a.chartId)).catch(() => {});
    return true;
  }
  async clearHit() {
    const list = this.list();
    const gone = list.filter(a => a.fired && a.from === 'chart').map(a => a.chartId);
    this.save(list.filter(a => !a.fired));
    if (gone.length) await this.writeChart(arr => arr.filter(c => !gone.includes(String(c && c.id)))).catch(() => {});
  }
  async fetchPrices(p) {
    const got = {};
    if (p.quotes.length) {
      const doc = await this.fetchJson(`${this.proxy}/quotes?tickers=${encodeURIComponent(p.quotes.join(','))}`);
      Object.assign(got, pricesFromQuotes(doc));
    }
    // when the live source refuses (it answers, but with no prices), the free daily closes stand in, at most 20 a round
    const missing = p.quotes.filter(id => got[id.toUpperCase()] == null && got[id] == null).slice(0, 20);
    await Promise.all([...p.yahoo, ...missing].map(async id => {
      const y = missing.includes(id) ? id.replace('.', '-') : id;   // BRK.B on /quotes is BRK-B on Yahoo
      const doc = await this.fetchJson(`${this.proxy}/yf-ohlc?symbol=${encodeURIComponent(y)}&range=5d&interval=1d&nowarehouse=1`);
      const px = priceFromBars(doc);
      if (px != null) got[id] = px;
    }));
    return got;
  }
  check() {
    if (this.busy) return this.busy;
    this.busy = this._check().finally(() => { this.busy = null; });
    return this.busy;
  }
  async _check() {
    let chart = null;
    try { chart = await this.readChart(); } catch (e) { chart = null; }
    let list = mergeChart(this.list(), chart);
    const p = plan(list);
    this.unsupported = p.unsupported;
    const hits = [];
    if (p.quotes.length || p.yahoo.length) {
      const got = await this.fetchPrices(p);
      const t = this.now();
      let live = [];
      try { live = (this.liveSymbols() || []).map(cleanSym); } catch (e) { live = []; }
      list = list.map(a => {
        const src = priceSource(a.sym);
        const px = src ? got[src.id] : undefined;
        if (px == null) return a;
        this.prices[a.sym] = { px, at: t };
        if (a.from === 'chart' && !a.fired && a.dir && live.includes(a.sym)) return { ...a, last: px, lastAt: t };
        const r = evaluate(a, px, t);
        if (r.hit) hits.push(r.alert);
        return r.alert;
      });
      this.at = new Date(t).toISOString();
    }
    // Alerts added or deleted while the prices were being read stay added or deleted.
    const done = new Map(list.map(a => [a.id, a]));
    this.save(mergeChart(this.list(), chart).map(a => done.get(a.id) || a));
    for (const a of hits) {
      this.notify({ title: describe(a), body: `Now ${fmtPx(a.firedPx)}. Your level was ${fmtPx(a.price)}.`, href: '/chart.html#s=' + encodeURIComponent(a.sym) });
      this.log(`price alert hit: ${describe(a)} at ${a.firedPx}`);
    }
    const chartHits = hits.filter(a => a.from === 'chart').map(a => a.chartId);
    if (chartHits.length) await this.writeChart(arr => arr.map(c => (chartHits.includes(String(c && c.id)) ? { ...c, fired: true } : c))).catch(() => {});
    return hits;
  }
  start() {
    this.stop();
    setTimeout(() => this.check().catch(() => {}), 20 * 1000);
    this.timer = setInterval(() => this.check().catch(() => {}), CHECK_MS);   // with no alerts a check only reads the chart's list
  }
  stop() { if (this.timer) clearInterval(this.timer); this.timer = null; }
}

module.exports = { PriceAlerts, CHART_KEY, priceSource, describe, makeAlert, mergeChart, evaluate, distance, plan, pricesFromQuotes, priceFromBars, fmtPx, cleanSym };
