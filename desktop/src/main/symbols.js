'use strict';
// Every stock and fund the engines cover, for the search box: type "nvidia" or "gold miners" and get the ticker.
// Built from the smart money footprints engine's two tables (stocks.json, about 4,100 stocks; etfs.json, about
// 4,200 funds), read once at start and twice a day after that. Each entry carries the engine's verdict, so the
// search result already says what smart money is doing. Nothing is made up: a ticker the tables do not list
// is still offered as a plain chart by the search box's own ticker rule.

const DOCS = { stocks: 'data/smart-money-footprints/stocks.json', etfs: 'data/smart-money-footprints/etfs.json' };
const REFRESH_MS = 12 * 60 * 60 * 1000;
const TICKER = /^[A-Z]{1,5}([.\-][A-Z]{1,2})?$/;

const num = (v) => (typeof v === 'number' && isFinite(v) ? v : null);
const str = (v) => (typeof v === 'string' && v.trim() ? v.trim() : '');

// A table document ({columns, rows}) as objects, keeping only the columns asked for.
function table(doc, cols) {
  if (!doc || !Array.isArray(doc.columns) || !Array.isArray(doc.rows)) return [];
  const at = Object.fromEntries(cols.map(c => [c, doc.columns.indexOf(c)]));
  return doc.rows.map(r => Object.fromEntries(cols.map(c => [c, at[c] >= 0 ? r[at[c]] : null])));
}

// Entries are compact arrays for the trip to the search box: [ticker, name, kind, group, size, verdict, score].
// kind: 's' stock, 'f' fund; group: sector or fund category; size: market value or fund assets in dollars.
function buildSymbolIndex(stocksDoc, etfsDoc) {
  const out = [], seen = new Set();
  const add = (t, n, kind, group, size, verdict, score) => {
    t = str(t).toUpperCase();
    if (!TICKER.test(t) || seen.has(t)) return;
    seen.add(t);
    out.push([t, str(n), kind, str(group), num(size), str(verdict), num(score) == null ? null : Math.round(score)]);
  };
  for (const r of table(stocksDoc, ['t', 'n', 'sec', 'mcap', 'verdict', 'score'])) add(r.t, r.n, 's', r.sec, r.mcap, r.verdict, r.score);
  for (const r of table(etfsDoc, ['t', 'n', 'cat', 'aum', 'verdict', 'score', 'lev', 'bear'])) {
    const lev = num(r.lev);
    const group = [str(r.cat), lev && Math.abs(lev) !== 1 ? `${Math.abs(lev)}x${r.bear ? ' inverse' : ''}` : r.bear ? 'inverse' : ''].filter(Boolean).join(', ');
    add(r.t, r.n, 'f', group, r.aum, r.verdict, r.score);
  }
  out.sort((a, b) => (b[4] || 0) - (a[4] || 0));
  return out;
}

class SymbolIndex {
  constructor({ fetchDoc, log, now, onChange }) {
    this.fetchDoc = fetchDoc;
    this.log = log || (() => {});
    this.now = now || (() => Date.now());
    this.onChange = onChange || (() => {});
    this.list = [];
    this.version = 0;
    this.asOf = '';
    this.timer = null;
  }
  start() { this.refresh().catch(() => {}); this.timer = setInterval(() => this.refresh().catch(() => {}), REFRESH_MS); }
  stop() { if (this.timer) clearInterval(this.timer); this.timer = null; }
  async refresh() {
    const [stocks, etfs] = await Promise.all([this.fetchDoc(DOCS.stocks), this.fetchDoc(DOCS.etfs)]);
    if (!stocks && !etfs) { this.log('symbols: no tables'); return this.list; }
    const list = buildSymbolIndex(stocks, etfs);
    if (!list.length) return this.list;
    this.list = list;
    this.asOf = str((stocks && stocks.as_of) || (etfs && etfs.as_of));
    this.version = this.now();
    this.onChange(this.state());
    return list;
  }
  state() { return { version: this.version, asOf: this.asOf, count: this.list.length }; }
  payload(have) { return have && have === this.version ? { version: this.version, same: true } : { version: this.version, asOf: this.asOf, list: this.list }; }
}

module.exports = { SymbolIndex, buildSymbolIndex, table, DOCS };
