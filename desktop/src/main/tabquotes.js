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
    this.timer = null;
  }
  get(sym) { return this.q[String(sym || '').toUpperCase()] || null; }
  async check() {
    let syms = [];
    try { syms = [...new Set((this.symbols() || []).map(s => String(s || '').toUpperCase()).filter(Boolean))].slice(0, 20); } catch (e) { syms = []; }
    if (!syms.length) return false;
    const quotes = new Map(), yahoo = new Map();
    for (const s of syms) {
      const src = priceSource(s);
      if (!src) continue;
      (src.kind === 'quote' ? quotes : yahoo).set(s, src.id);
    }
    let changed = false;
    const t = this.now();
    const put = (s, v) => {
      if (!v) return;
      const old = this.q[s];
      if (!old || old.px !== v.px || old.chgPct !== v.chgPct) changed = true;
      this.q[s] = { ...v, at: t };
    };
    if (quotes.size) {
      const ids = [...new Set(quotes.values())];
      const doc = await this.fetchJson(`${this.proxy}/quotes?tickers=${encodeURIComponent(ids.join(','))}`).catch(() => null);
      const got = fromQuotes(doc);
      for (const [s, id] of quotes) put(s, got[id]);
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
    if (changed) this.onChange();
    return changed;
  }
  start() {
    this.stop();
    this.first = setTimeout(() => this.check().catch(() => {}), 8 * 1000);
    this.timer = setInterval(() => this.check().catch(() => {}), 60 * 1000);
  }
  stop() { clearTimeout(this.first); clearInterval(this.timer); this.timer = null; }
}

module.exports = { TabQuotes, fromQuotes, fromBars };
