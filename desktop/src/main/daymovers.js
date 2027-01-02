'use strict';
// The day's top gainers and losers among the largest US stocks, for the bottom bar (Khalid, 2026-12-13: "add to the
// bar ... top stocks that are pumping for the day and top stocks that are dumping for the day").
// The universe is the 200 largest stocks by market value from the app's symbol index (stocks table, biggest first).
// Prices come from the data proxy's live /quotes (60 symbols a request, so four requests) every 3 minutes; outside
// market hours the change is the last session's.
const num = (v) => { const n = typeof v === 'number' ? v : parseFloat(v); return isFinite(n) ? n : null; };
const r2 = (v) => Math.round(v * 100) / 100;
const BATCH = 50, TOP = 5;

// symbol index entries [ticker, name, kind, group, size, ...] -> the largest N stock tickers the proxy can quote
function universe(list, n = 200) {
  return (list || []).filter(e => e && e[2] !== 'f' && /^[A-Z]{1,5}([.\-][A-Z])?$/.test(e[0])).slice(0, n).map(e => ({ t: e[0], n: e[1] || '' }));
}
// quotes -> { up: top gainers, dn: top losers, n: how many were read }
function rank(quotes, names, top = TOP) {
  const rows = [];
  for (const [t, q] of Object.entries(quotes || {})) {
    const px = num(q && q.price), pc = num(q && q.prevClose);
    let ch = num(q && q.changePct);
    if (px == null || px <= 0) continue;
    if (pc != null && pc > 0) ch = (px / pc - 1) * 100;
    if (ch == null || Math.abs(ch) > 80) continue;   // a missing or broken previous close, not a real move
    rows.push({ t, n: (names && names[t]) || '', px: r2(px), chgPct: r2(ch) });
  }
  const up = rows.filter(r => r.chgPct > 0).sort((a, b) => b.chgPct - a.chgPct).slice(0, top);
  const dn = rows.filter(r => r.chgPct < 0).sort((a, b) => a.chgPct - b.chgPct).slice(0, top);
  return { up, dn, n: rows.length };
}

class DayMovers {
  constructor({ fetchJson, proxy, symbols, onChange, log, now }) {
    this.fetchJson = fetchJson;
    this.proxy = proxy;
    this.symbols = symbols;            // () => symbol index list
    this.onChange = onChange || (() => {});
    this.log = log || (() => {});
    this.now = now || Date.now;
    this.data = null;
  }
  state() { return this.data; }
  async refresh() {
    const uni = universe(this.symbols && this.symbols());
    if (uni.length < 20) return null;
    const names = {}; uni.forEach(u => { names[u.t] = u.n; });
    const quotes = {};
    for (let i = 0; i < uni.length; i += BATCH) {
      const ids = uni.slice(i, i + BATCH).map(u => u.t.replace('-', '.'));
      const doc = await this.fetchJson(`${this.proxy}/quotes?tickers=${encodeURIComponent(ids.join(','))}`).catch(() => null);
      const t = doc && doc.tickers;
      if (t && typeof t === 'object') for (const k of Object.keys(t)) quotes[k.toUpperCase().replace('.', '-')] = t[k];
    }
    let r = rank(quotes, names), from = 'live';
    // The live source can refuse (Jan 1 2027: the stock quote provider's monthly limit was spent and /quotes answered with
    // no prices). Then the last two daily closes from the free daily bars stand in, read at most every 15 minutes, six at a
    // time, and the bar says where the moves come from.
    if (!r.n) {
      if (this.data && this.data.from === 'daily' && this.now() - Date.parse(this.data.at) < 15 * 60 * 1000) return this.data;
      this.log('day movers: no live quotes, reading daily closes');
      const daily = {}, todo = uni.slice();
      const one = async () => {
        for (let u = todo.shift(); u; u = todo.shift()) {
          const doc = await this.fetchJson(`${this.proxy}/yf-ohlc?symbol=${encodeURIComponent(u.t)}&range=5d&interval=1d&nowarehouse=1`).catch(() => null);
          const c = (doc && Array.isArray(doc.bars) ? doc.bars : []).map(b => num(b && b.close)).filter(v => v != null && v > 0);
          if (c.length > 1) daily[u.t] = { price: c[c.length - 1], prevClose: c[c.length - 2] };
        }
      };
      await Promise.all(Array.from({ length: 6 }, one));
      r = rank(daily, names); from = 'daily';
    }
    if (!r.n) { this.log('day movers: no quotes'); return null; }
    const next = { ...r, of: uni.length, from, at: new Date(this.now()).toISOString() };
    const same = this.data && JSON.stringify([this.data.up, this.data.dn]) === JSON.stringify([next.up, next.dn]);
    this.data = next;
    if (!same) this.onChange(next);
    return next;
  }
  start() {
    this.stop();
    this.first = setTimeout(() => this.refresh().catch(() => {}), 15 * 1000);
    this.timer = setInterval(() => this.refresh().catch(() => {}), 3 * 60 * 1000);
  }
  stop() { clearTimeout(this.first); clearInterval(this.timer); this.timer = null; }
}

module.exports = { DayMovers, universe, rank };
