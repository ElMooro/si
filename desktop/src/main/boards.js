'use strict';
// "Smart money boards": the smart money footprints engine's daily lists, in the app's menu.
// One document (data/smart-money-footprints.json, about 150 KB) carries every board: the stocks that just
// turned to buying or selling, where several kinds of smart money agree, insider buying, and the read on
// every asset class. Each stock row opens its chart; nothing is filled in when the engine left a board empty.
// When a stock that is on an open chart or carries a price alert turns to buying or selling, a toast says so
// (once per engine day). The functions above the class are pure (unit tested); SmartBoards does the fetching.

const DOC = 'data/smart-money-footprints.json';
const PAGE = '/smart-money-footprints.html';
const REFRESH_MS = 30 * 60 * 1000;
const ROWS = 8;

const BOARDS = [
  { id: 'turned', label: 'Turned', title: 'Turned to buying or selling since the engine\'s last run' },
  { id: 'buying', label: 'Buying', title: 'Several kinds of smart money buying together (the engine\'s confluence list)' },
  { id: 'selling', label: 'Selling', title: 'Several kinds of smart money selling together (the engine\'s confluence list)' },
  { id: 'insiders', label: 'Insiders', title: 'Company insiders buying their own stock' },
  { id: 'assets', label: 'Assets', title: 'Every asset class: gold and metals, energy, farm goods, crypto, indices, bonds, currencies' },
];

const num = (v) => (typeof v === 'number' && isFinite(v) ? v : null);
const str = (v) => (typeof v === 'string' && v.trim() ? v.trim() : '');
const sentence = (s) => (s ? s.charAt(0).toUpperCase() + s.slice(1).toLowerCase() : '');
function money(v) {
  if (v == null) return '';
  const a = Math.abs(v);
  if (a >= 1e12) return `$${(a / 1e12).toFixed(1)}T`;
  if (a >= 1e9) return `$${(a / 1e9).toFixed(a >= 1e10 ? 0 : 1)}B`;
  if (a >= 1e6) return `$${(a / 1e6).toFixed(0)}M`;
  return `$${Math.round(a)}`;
}
const scoreText = (s) => (s == null ? '' : `${s > 0 ? '+' : ''}${s.toFixed(0)}`);
const toneOf = (v, s) => (/BUY/.test(v) ? 'good' : /SELL/.test(v) ? 'bad' : s != null && s >= 20 ? 'good' : s != null && s <= -20 ? 'bad' : 'warn');

function stockRow(r, extra) {
  if (!r || typeof r !== 'object') return null;
  const t = str(r.t).toUpperCase();
  if (!/^[A-Z]{1,5}([.\-][A-Z]{1,2})?$/.test(t)) return null;
  const score = num(r.score), verdict = str(r.verdict).toUpperCase();
  return {
    t, name: str(r.n), score, verdict: sentence(verdict), tone: toneOf(verdict, score),
    value: scoreText(score),
    sub: [extra, str(r.sec), money(num(r.mcap))].filter(Boolean).join(' · '),
  };
}

function turnedRows(b) {
  const up = (Array.isArray(b.turned_buying) ? b.turned_buying : []).map(r => ({ r, how: 'turned buying' }));
  const dn = (Array.isArray(b.turned_selling) ? b.turned_selling : []).map(r => ({ r, how: 'turned selling' }));
  return up.concat(dn)
    .sort((a, c) => (num(c.r.mcap) || 0) - (num(a.r.mcap) || 0))
    .map(({ r, how }) => {
      const p = num(r.prev_score);
      return stockRow(r, `${how}${p != null ? ' from ' + scoreText(p) : ''}`);
    }).filter(Boolean);
}

function insiderRows(b) {
  return (Array.isArray(b.insider_buying) ? b.insider_buying : []).map(r => {
    const n = num(r.ins_b);
    return stockRow(r, n ? `${n} insider${n === 1 ? '' : 's'} buying` : 'insiders buying');
  }).filter(Boolean);
}

function assetRows(doc) {
  const classes = doc && doc.assets && Array.isArray(doc.assets.classes) ? doc.assets.classes : [];
  return classes.map(c => {
    const mean = num(c.mean);
    if (!str(c.label) || mean == null) return null;
    const sub = [
      num(c.buying) != null && num(c.selling) != null ? `${c.buying} buying, ${c.selling} selling of ${c.scored != null ? c.scored : c.markets}` : '',
      str(c.top) ? `best ${c.top}` : '', str(c.bottom) && c.bottom !== c.top ? `worst ${c.bottom}` : '',
    ].filter(Boolean).join(' · ');
    return { id: str(c.id), name: c.label, score: mean, tone: toneOf('', mean), value: scoreText(mean), sub };
  }).filter(Boolean);
}

// The menu's state: the market's breadth line and every board's first rows.
function buildBoards(doc) {
  if (!doc || typeof doc !== 'object' || !doc.boards) return null;
  const b = doc.boards;
  const fp = doc.market && doc.market.footprints;
  const breadth = fp && num(fp.buying_share_pct) != null && num(fp.selling_share_pct) != null
    ? `${fp.buying_share_pct.toFixed(0)}% of stocks buying, ${fp.selling_share_pct.toFixed(0)}% selling` : '';
  const rows = {
    turned: turnedRows(b),
    buying: (b.confluence_buying || []).map(r => stockRow(r)).filter(Boolean),
    selling: (b.confluence_selling || []).map(r => stockRow(r)).filter(Boolean),
    insiders: insiderRows(b),
    assets: assetRows(doc),
  };
  return {
    asOf: str(doc.as_of), generatedAt: str(doc.generated_at), breadth,
    boards: BOARDS.map(x => ({ ...x, total: rows[x.id].length, rows: rows[x.id].slice(0, ROWS) })),
    href: PAGE,
  };
}

// Stocks the user is looking at that just turned: [{t, how, score, prev}].
function turnsFor(doc, symbols) {
  const want = new Set((symbols || []).map(s => String(s).toUpperCase()));
  if (!doc || !doc.boards || !want.size) return [];
  const out = [];
  for (const [k, how] of [['turned_buying', 'buying'], ['turned_selling', 'selling']]) {
    for (const r of doc.boards[k] || []) {
      const t = str(r && r.t).toUpperCase();
      if (want.has(t)) out.push({ t, name: str(r.n), how, score: num(r.score), prev: num(r.prev_score) });
    }
  }
  return out;
}

class SmartBoards {
  constructor({ fetchDoc, store, notify, symbols, onChange, log, now }) {
    this.fetchDoc = fetchDoc;
    this.store = store;
    this.notify = notify || (() => {});
    this.symbols = symbols || (() => []);
    this.onChange = onChange || (() => {});
    this.log = log || (() => {});
    this.now = now || (() => Date.now());
    this.current = null;
    this.timer = null;
  }
  state() { return this.current; }
  start() { this.refresh().catch(() => {}); this.timer = setInterval(() => this.refresh().catch(() => {}), REFRESH_MS); }
  stop() { if (this.timer) clearInterval(this.timer); this.timer = null; }
  async refresh() {
    const doc = await this.fetchDoc(DOC);
    if (!doc) { this.log('boards: no document'); return this.current; }
    const next = buildBoards(doc);
    if (!next) return this.current;
    next.at = this.now();
    this.current = next;
    this.onChange(next);
    this.toastTurns(doc);
    return next;
  }
  toastTurns(doc) {
    if (!this.store || this.store.get('smTurnToasts') === false) return [];
    const day = str(doc.as_of);
    const seen = this.store.get('smTurnSeen') || {};
    const fresh = turnsFor(doc, this.symbols()).filter(x => seen[x.t] !== `${day}:${x.how}`);
    for (const x of fresh) {
      seen[x.t] = `${day}:${x.how}`;
      this.notify({
        title: `${x.t}: smart money turned ${x.how}`,
        body: `${x.name ? x.name + '. ' : ''}Score ${scoreText(x.score)}${x.prev != null ? ', was ' + scoreText(x.prev) : ''} (engine day ${day}).`,
        chart: x.t,
      });
    }
    if (fresh.length) {
      const keys = Object.keys(seen);
      if (keys.length > 300) keys.slice(0, keys.length - 300).forEach(k => delete seen[k]);
      this.store.set('smTurnSeen', seen);
    }
    return fresh;
  }
}

module.exports = { SmartBoards, buildBoards, turnsFor, stockRow, assetRows, BOARDS, DOC, PAGE };
