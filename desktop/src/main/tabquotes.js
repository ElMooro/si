'use strict';
// Live last price and day change for the symbols on open chart tabs, shown on each tab like TradingView's tab strip
// (2026-12-13, from his TradingView photos). US stocks and funds come from the data proxy's /quotes in one request a
// minute; indexes, futures, currencies and crypto from Yahoo daily bars every 5 minutes (change = last two closes).
const { priceSource } = require('./alerts');

const num = (v) => { const n = typeof v === 'number' ? v : parseFloat(v); return isFinite(n) ? n : null; };
const r2 = (v) => Math.round(v * 100) / 100;

// /quotes answer -> { ID: { px, chgPct } }
function fromQuotes(doc) {
  const out = {};
  const t = doc && doc.tickers;
  if (t && typeof t === 'object') {
    for (const k of Object.keys(t)) {
      const q = t[k] || {};
      const px = num(q.price);
      if (px == null || px <= 0) continue;
      let ch = num(q.changePct);
      const pc = num(q.prevClose);
      if (ch == null && pc != null && pc > 0) ch = (px / pc - 1) * 100;
      out[k.toUpperCase()] = { px, chgPct: ch == null ? null : r2(ch) };
    }
  }
  return out;
}
// /series answer (the data proxy's directory: FRED and other economic series, standard names, anything with no live
// quote) -> { px, chgPct } or, for a series measured in percent (yields, rates), { px, chgPts }: the change from the
// observation before, with that observation's date (2026-12-29: every chart tab shows a change, FRED tabs too).
function fromSeries(doc) {
  const obs = (doc && Array.isArray(doc.obs) ? doc.obs : []).filter(o => Array.isArray(o) && num(o[1]) != null);
  if (!obs.length) return null;
  const last = obs[obs.length - 1], prev = obs.length > 1 ? obs[obs.length - 2] : null;
  const px = num(last[1]), pv = prev ? num(prev[1]) : null;
  const out = { px, asOf: String(last[0]).slice(0, 10), basis: 'obs' };
  if (pv == null) return out;
  if (/percent|%|pct|basis point|rate/i.test(String(doc.unit || '')) || px <= 0 || pv <= 0) out.chgPts = r2(px - pv);
  else out.chgPct = r2((px / pv - 1) * 100);
  return out;
}
// yf-ohlc bars -> { px, chgPct } from the last two closes
function fromBars(doc) {
  const bars = (doc && Array.isArray(doc.bars) ? doc.bars : []).map(b => num(b && b.close)).filter(c => c != null && c > 0);
  if (!bars.length) return null;
  const px = bars[bars.length - 1], pc = bars.length > 1 ? bars[bars.length - 2] : null;
  return { px, chgPct: pc ? r2((px / pc - 1) * 100) : null };
}

class TabQuotes {
  constructor({ fetchJson, proxy, symbols, onChange, now }) {
    this.fetchJson = fetchJson;
    this.proxy = proxy;
    this.symbols = symbols;          // () => [symbol]
    this.onChange = onChange || (() => {});
    this.now = now || Date.now;
    this.q = {};                     // symbol -> { px, chgPct, at }
    this.yAt = {};                   // yahoo id -> last read time
    this.sAt = {};                   // symbol -> last /series read time
    this.miss = {};                  // symbol -> live reads in a row that came back empty
    this.sOk = {};                   // symbol -> whether its last series read gave a figure
    this.missAt = {};                // symbol -> when the live read last came back empty
    this.timer = null;
  }
  get(sym) { return this.q[String(sym || '').toUpperCase()] || null; }
  async check() {
    let syms = [];
    try { syms = [...new Set((this.symbols() || []).map(s => String(s || '').toUpperCase()).filter(Boolean))].slice(0, 20); } catch (e) { syms = []; }
    if (!syms.length) return false;
    const quotes = new Map(), yahoo = new Map();
    const series = new Map(), t0 = this.now();
    for (const s of syms) {
      const src = priceSource(s);
      // No live quote (FRED and other economic series, spreads, standard names), or the live route came back empty:
      // the directory's /series answers for it instead (a coin Yahoo spells otherwise, like PEPE).
      if (src && this.miss[s] && t0 - (this.missAt[s] || 0) > 15 * 60 * 1000) this.miss[s] = 0;   // try the live route again
      if (!src || (this.miss[s] || 0) >= 1) { series.set(s, /^FRED:/.test(s) ? 'fred:' + s.slice(5) : s); continue; }
      (src.kind === 'quote' ? quotes : yahoo).set(s, src.id);
    }
    let changed = false;
    const t = this.now();
    const put = (s, v) => {
      if (!v) { this.miss[s] = (this.miss[s] || 0) + 1; this.missAt[s] = t; return; }
      if (v.basis !== 'obs') this.miss[s] = 0;
      const old = this.q[s];
      if (!old || old.px !== v.px || old.chgPct !== v.chgPct || old.chgPts !== v.chgPts) changed = true;
      this.q[s] = { ...v, at: t };
    };
    if (quotes.size) {
      const ids = [...new Set(quotes.values())];
      const doc = await this.fetchJson(`${this.proxy}/quotes?tickers=${encodeURIComponent(ids.join(','))}`).catch(() => null);
      const got = fromQuotes(doc);
      for (const [s, id] of quotes) put(s, got[id]);
      // the live source can refuse (Jan 1 2027: the stock quote provider's monthly limit was spent and /quotes came back empty):
      // those tabs then take the free daily closes, so a chart tab never sits on "…"
      for (const [s, id] of quotes) if (!got[id]) yahoo.set(s, id.replace('.', '-'));   // BRK.B is BRK-B there
    }
    let n = 0;
    for (const [s, id] of yahoo) {
      if (n >= 8) break;
      if (this.yAt[id] && t - this.yAt[id] < 5 * 60 * 1000 && this.q[s]) continue;
      n++;
      this.yAt[id] = t;
      const doc = await this.fetchJson(`${this.proxy}/yf-ohlc?symbol=${encodeURIComponent(id)}&range=5d&interval=1d&nowarehouse=1`).catch(() => null);
      put(s, fromBars(doc));
    }
    for (const s of [...quotes.keys(), ...yahoo.keys()]) if (!this.q[s] && (this.miss[s] || 0) >= 1 && !series.has(s)) series.set(s, s);
    // Series move once a day or less: each is read at most every 30 minutes, six a round, through the proxy's cache.
    // A read that came back empty or failed is tried again after 90 seconds, not 30 minutes (a busy proxy once left a
    // FRED tab blank for half an hour).
    let m = 0;
    for (const [s, id] of series) {
      if (m >= 6) break;
      if (this.sAt[s] && t - this.sAt[s] < (this.sOk[s] ? 30 * 60 * 1000 : 90 * 1000)) continue;
      m++;
      this.sAt[s] = t;
      const doc = await this.fetchJson(`${this.proxy}/series?id=${encodeURIComponent(id)}`).catch(() => null);
      const v = fromSeries(doc);
      this.sOk[s] = !!v;
      if (v) put(s, v);
    }
    if (changed) this.onChange();
    return changed;
  }
  // A tab just opened on a symbol with no figure yet: read within a few seconds instead of waiting for the minute.
  nudge() {
    let syms = [];
    try { syms = (this.symbols() || []).map(x => String(x || '').toUpperCase()).filter(Boolean); } catch (e) { syms = []; }
    if (!syms.some(x => !this.q[x])) return false;
    clearTimeout(this.nudgeT);
    this.nudgeT = setTimeout(() => this.check().catch(() => {}), 3000);
    return true;
  }
  start() {
    this.stop();
    this.first = setTimeout(() => this.check().catch(() => {}), 8 * 1000);
    this.timer = setInterval(() => this.check().catch(() => {}), 60 * 1000);
  }
  stop() { clearTimeout(this.first); clearTimeout(this.nudgeT); clearInterval(this.timer); this.timer = null; }
}

module.exports = { TabQuotes, fromQuotes, fromBars, fromSeries };
