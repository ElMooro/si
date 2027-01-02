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
  { id: 'bonds', label: 'Bonds', title: 'Treasury bills, short, 10-year and long Treasuries, corporate and junk bonds: money in or out of their funds and the smart money read' },
  { id: 'world', label: 'World', title: 'Money flowing into the US, Europe, Japan, Korea, Hong Kong and China, developed, emerging and frontier markets, through their US-listed funds' },
];
const ASSETS_DOC = 'data/smart-money-footprints/assets.json';
const ETFS_DOC = 'data/smart-money-footprints/etfs.json';
// Khalid, 2026-12-13: "In smart money you should also add corp bonds, long term treasuries and short term treasuries,
// junk bonds ... Also add global capital flows ... how much money flowing into USA, EU, Japan, korea, hong kong,
// developped world, emerging markets, frontier markets."
const BOND_ORDER = ['tbills', 'ust_2y', 'ust_10y', 'ust_30y', 'ig_credit', 'hy_credit', 'tips', 'loans', 'mbs', 'munis', 'em_debt'];
const BOND_NAMES = { tbills: 'Treasury bills', ust_2y: 'Short Treasuries', ust_10y: '10-year Treasuries', ust_30y: 'Long Treasuries', ig_credit: 'Corporate bonds',
  hy_credit: 'Junk bonds', tips: 'Inflation-protected', loans: 'Leveraged loans', mbs: 'Mortgage bonds', munis: 'Municipal bonds', em_debt: 'Emerging market bonds' };
// Regions through their US-listed funds. US-listed frontier funds closed (FM in 2024), so frontier is read through
// the frontier countries that still have one: Vietnam and Argentina.
const REGIONS = [
  { id: 'us', name: 'United States', chart: 'SPY', funds: ['SPY', 'VOO', 'IVV', 'VTI', 'SPLG', 'ITOT', 'SCHB', 'QQQ', 'IWM', 'DIA'] },
  { id: 'eu', name: 'Europe', chart: 'VGK', funds: ['VGK', 'IEUR', 'EZU', 'FEZ', 'HEDJ', 'IEV', 'EWG', 'EWU', 'EWQ', 'EWI', 'EWP', 'EWL', 'EWN', 'EWD'] },
  { id: 'jp', name: 'Japan', chart: 'EWJ', funds: ['EWJ', 'BBJP', 'DXJ', 'FLJP', 'HEWJ', 'JPXN', 'DBJP'] },
  { id: 'kr', name: 'Korea', chart: 'EWY', funds: ['EWY', 'FLKR'] },
  { id: 'hk', name: 'Hong Kong and China', chart: 'EWH', funds: ['EWH', 'FXI', 'MCHI', 'KWEB', 'GXC', 'FLCH', 'CQQQ'] },
  { id: 'dev', name: 'Developed outside the US', chart: 'VEA', funds: ['VEA', 'IEFA', 'EFA', 'SCHF', 'SPDW', 'IDEV', 'EFG', 'EFV'] },
  { id: 'em', name: 'Emerging markets', chart: 'IEMG', funds: ['IEMG', 'VWO', 'EEM', 'SPEM', 'SCHE', 'AVEM', 'EMXC', 'FNDE'] },
  { id: 'fm', name: 'Frontier markets', chart: 'VNM', funds: ['VNM', 'ARGT'], note: 'read through Vietnam and Argentina funds' },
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


const flowText = (v) => (v == null ? '–' : (v > 0 ? '+' : v < 0 ? '−' : '') + money(Math.abs(v)));
const flowTone = (m, base) => (m == null || !base ? 'warn' : m / base > 0.005 ? 'good' : m / base < -0.005 ? 'bad' : 'warn');

// Bond markets from the asset read: money in or out of their funds over a week and a month, the score, the main funds.
function bondRows(doc) {
  const ms = doc && Array.isArray(doc.markets) ? doc.markets.filter(m => m && m.cls === 'bonds') : [];
  const byId = {};
  ms.forEach(m => { byId[m.id] = m; });
  return BOND_ORDER.filter(id => byId[id]).map(id => {
    const m = byId[id];
    const etfs = Array.isArray(m.etfs) ? m.etfs : [];
    const sum = (k) => { const v = etfs.map(e => num(e[k])).filter(x => x != null); return v.length ? v.reduce((a, b) => a + b, 0) : null; };
    const w5 = sum('w5'), w20 = sum('w20'), aum = sum('aum');
    const score = num(m.score), verdict = str(m.verdict).toUpperCase();
    const top = etfs.slice(0, 3).map(e => `${str(e.t)} ${flowText(num(e.w20))}`).join(', ');
    const flowsWhy = m.legs && m.legs.flows ? str(m.legs.flows.why) : '';
    return {
      id, name: BOND_NAMES[id] || str(m.name), chart: etfs[0] ? str(etfs[0].t) : '', href: PAGE + '#fp-assets',
      value: flowText(w20), m1: w20, w1: w5, aum, score, verdict: sentence(verdict), tone: flowTone(w20, aum),
      sub: [`1W ${flowText(w5)}`, score != null ? `score ${scoreText(score)}${verdict ? ' ' + sentence(verdict).toLowerCase() : ''}` : '', top].filter(Boolean).join(' · '),
      tip: [`${str(m.name)}: ${flowText(w20)} over a month and ${flowText(w5)} over a week into its ${etfs.length} largest funds (${money(aum)} held).`,
        score != null ? `Smart money read ${scoreText(score)} (${sentence(verdict).toLowerCase() || 'mixed'}).` : '', flowsWhy ? 'Flows: ' + flowsWhy : '',
        Object.entries(m.legs || {}).filter(([k]) => k !== 'flows').map(([k, l]) => `${k}: ${str(l && l.why)}`).filter(x => !/: $/.test(x)).join('\n'),
        'Click to chart ' + (etfs[0] ? etfs[0].t : 'its main fund') + '. Ctrl+click for every asset.'].filter(Boolean).join('\n'),
    };
  });
}

// Regions from the ETF table: money in or out over a day, a week, a month and three months, summed over their funds.
function worldRows(doc) {
  const cols = doc && Array.isArray(doc.columns) ? doc.columns : [];
  const ix = {};
  cols.forEach((c, i) => { ix[c] = i; });
  const rows = {};
  (doc && Array.isArray(doc.rows) ? doc.rows : []).forEach(r => { rows[r[ix.t]] = r; });
  if (ix.t == null || !Object.keys(rows).length) return [];
  const get = (r, k) => (ix[k] == null ? null : num(r[ix[k]]));
  return REGIONS.map(g => {
    const have = g.funds.filter(t => rows[t]);
    if (!have.length) return null;
    const sum = (k) => { const v = have.map(t => get(rows[t], k)).filter(x => x != null); return v.length ? v.reduce((a, b) => a + b, 0) : null; };
    const cover = (k) => have.filter(t => get(rows[t], k) != null).length;
    const aum = sum('aum'), d1 = sum('w1'), w1 = sum('w5'), m1 = sum('w20');
    const m3 = cover('w60') >= Math.max(1, Math.ceil(have.length / 2)) ? sum('w60') : null;
    const funds = have.map(t => ({ t, m1: get(rows[t], 'w20'), aum: get(rows[t], 'aum') })).sort((a, b) => (b.aum || 0) - (a.aum || 0));
    const top = funds.slice(0, 3).map(f => `${f.t} ${flowText(f.m1)}`).join(', ');
    return {
      id: g.id, name: g.name, chart: g.chart, href: PAGE + '#fp-flows', value: flowText(m1), d1, w1, m1, m3, aum, tone: flowTone(m1, aum),
      sub: [`1W ${flowText(w1)}`, m3 != null ? `3M ${flowText(m3)}` : '', aum ? `${money(aum)} held` : '', top].filter(Boolean).join(' · '),
      tip: [`${g.name}: ${flowText(m1)} over a month into its US-listed funds (${have.length} funds, ${money(aum)} held${g.note ? '; ' + g.note : ''}).`,
        `Day ${flowText(d1)}, week ${flowText(w1)}${m3 != null ? ', three months ' + flowText(m3) : ''}.`,
        'Money in or out is creations less redemptions.', 'Funds: ' + funds.map(f => `${f.t} ${flowText(f.m1)}`).join(', '),
        'Click to chart ' + g.chart + '. Ctrl+click for every fund\'s flows.'].join('\n'),
    };
  }).filter(Boolean);
}

// The menu's state: the market's breadth line and every board's first rows.
function buildBoards(doc, extra = {}) {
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
    bonds: bondRows(extra.assets),
    world: worldRows(extra.etfs),
  };
  return {
    asOf: str(doc.as_of), generatedAt: str(doc.generated_at), breadth,
    boards: BOARDS.map(x => ({ ...x, total: rows[x.id].length, rows: rows[x.id].slice(0, x.id === 'bonds' ? 11 : ROWS) })),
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
    const extra = {};
    for (const [k, key] of [['assets', ASSETS_DOC], ['etfs', ETFS_DOC]]) {
      try { extra[k] = await this.fetchDoc(key); } catch (e) { extra[k] = null; }
    }
    const next = buildBoards(doc, extra);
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

module.exports = { SmartBoards, buildBoards, turnsFor, stockRow, assetRows, bondRows, worldRows, REGIONS, BOARDS, DOC, PAGE, ASSETS_DOC, ETFS_DOC };
