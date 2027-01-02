'use strict';
// "Sectors": how each of the 11 SPDR sector funds did against the S&P 500 (SPY) over a day, a week, a month,
// three months and six months, from the sector research engine (data/sector-rotation.json). The engine
// measures excess return in percentage points between two closes; nothing here is estimated or filled in.
// A sector whose engine comparison is missing for a span shows no number for that span.
// The functions above the class are pure (unit tested); SectorBoard does the fetching.

const DOC = 'data/sector-rotation.json';
const PAGE = '/sectors.html';
const REFRESH_MS = 3 * 60 * 60 * 1000;
const SPANS = [
  { id: '1', label: '1D', words: 'the last day' },
  { id: '5', label: '1W', words: 'the last week' },
  { id: '21', label: '1M', words: 'the last month' },
  { id: '63', label: '3M', words: 'the last 3 months' },
  { id: '126', label: '6M', words: 'the last 6 months' },
];

// Second board, "Sector money": per fund, the money that came in or went out (creations and redemptions, from the
// smart money footprints engine), the 13F managers holding it now against the quarter before and what they net
// bought, and the mutual funds (N-PORT) holding it. SPY first, then the sector funds.
const MONEY_DOCS = { etfs: 'data/smart-money-footprints/etfs.json', inst: 'data/institutions/stocks.json', nport: 'data/fund-owners/stocks.json' };
const HOLDER_MS = 12 * 60 * 60 * 1000;
const BENCH = 'SPY';
const SECTOR_FUNDS = ['XLK', 'XLF', 'XLV', 'XLY', 'XLP', 'XLE', 'XLI', 'XLU', 'XLB', 'XLRE', 'XLC'];
const MONEY_SPANS = [
  { id: 'w5', label: '1W', words: 'the last 5 sessions', kind: 'flow' },
  { id: 'w20', label: '1M', words: 'the last 20 sessions', kind: 'flow' },
  { id: 'w60', label: '3M', words: 'the last 60 sessions', kind: 'flow' },
  { id: 'inst', label: '13F', words: 'the last quarter', kind: 'inst' },
];

const num = (v) => (typeof v === 'number' && isFinite(v) ? v : null);
const str = (v) => (typeof v === 'string' && v.trim() ? v.trim() : '');

function excess(c) {
  if (!c || typeof c !== 'object' || c.status !== 'available') return null;
  return num(c.excess_percentage_points);
}

function buildSectors(doc) {
  if (!doc || !Array.isArray(doc.sectors)) return null;
  const rows = [];
  for (const s of doc.sectors) {
    const t = str(s && (s.ticker || s.symbol)).toUpperCase();
    if (!/^[A-Z]{2,5}$/.test(t)) continue;
    const ex = {};
    for (const sp of SPANS) { const v = excess(s.comparisons && s.comparisons[sp.id]); if (v != null) ex[sp.id] = Math.round(v * 100) / 100; }
    const sub = s.subsector && typeof s.subsector === 'object' ? s.subsector : null;
    const subT = sub ? str(sub.symbol).toUpperCase() : '';
    const subEx = sub ? excess(sub.comparison) : null;
    rows.push({
      t, name: str(s.name) || t,
      close: num(s.price && s.price.close),
      ex,
      inner: subT && subEx != null ? { t: subT, ex: Math.round(subEx * 100) / 100 } : null,
    });
  }
  if (!rows.length) return null;
  return { asOf: str(doc.reference_date), generatedAt: str(doc.generated_at), spans: SPANS.map(({ id, label, words }) => ({ id, label, words })), rows, href: PAGE };
}

// Sorted best to worst for one span; sectors with no number for it go last, in the engine's order.
function rankSectors(rows, span) {
  const has = rows.filter(r => r.ex[span] != null).sort((a, b) => b.ex[span] - a.ex[span]);
  return has.concat(rows.filter(r => r.ex[span] == null));
}

function tableMap(doc, want) {
  const out = {};
  if (!doc || !Array.isArray(doc.rows)) return out;
  const cols = Array.isArray(doc.columns) ? doc.columns : Array.isArray(doc.cols) ? doc.cols : null;
  if (!cols) return out;
  const ti = cols.indexOf('t');
  if (ti < 0) return out;
  for (const r of doc.rows) {
    if (!Array.isArray(r)) continue;
    const t = str(r[ti]).toUpperCase();
    if (!want.has(t)) continue;
    const o = {};
    cols.forEach((c, i) => { o[c] = r[i]; });
    out[t] = o;
  }
  return out;
}
const pctOf = (a, b) => (a != null && b != null && b > 0 ? Math.round(1000 * a / b) / 10 : null);
const sgn = (v, cut) => (v == null ? 0 : v >= cut ? 1 : v <= -cut ? -1 : 0);

// Accumulating or dumping, from the holders only (not the money in or out): 13F managers' net buying as a share of
// their stake (beyond 1%), the change in how many managers hold it (beyond 1%), and mutual funds' net buying as a
// share of their stake (beyond 5%). Two or more agreeing makes the call; otherwise "mixed".
function holderStance(i, f) {
  const parts = [];
  let score = 0;
  if (i) {
    const a = sgn(i.netPct, 1), b = sgn(pctOf(i.dh, i.hb), 1);
    score += a + b;
    if (a) parts.push(`13F managers net ${a > 0 ? 'bought' : 'sold'} ${Math.abs(i.netPct)}% of their stake`);
    if (b) parts.push(`${Math.abs(i.dh)} ${b > 0 ? 'more' : 'fewer'} managers hold it`);
  }
  if (f) {
    const c = sgn(f.netPct, 5);
    score += c;
    if (c) parts.push(`mutual funds net ${c > 0 ? 'bought' : 'sold'} ${Math.abs(f.netPct)}% of their stake`);
  }
  const label = !i && !f ? '' : score >= 2 ? 'accumulating' : score <= -2 ? 'dumping' : 'mixed';
  return { label, score, why: parts };
}

function buildSectorMoney(docs, tickers) {
  const list = [BENCH].concat((tickers && tickers.length ? tickers : SECTOR_FUNDS).filter(t => t !== BENCH));
  const want = new Set(list);
  const E = tableMap(docs && docs.etfs, want), I = tableMap(docs && docs.inst, want), N = tableMap(docs && docs.nport, want);
  const rows = [];
  for (const t of list) {
    const e = E[t], ir = I[t], nr = N[t];
    if (!e && !ir && !nr) continue;
    const h = num(ir && ir.h), hb = num(ir && ir.hb), inet = num(ir && ir.net), ival = num(ir && ir.val);
    const inst = ir && h != null ? { h, hb, dh: hb != null ? h - hb : null, net: inet, netPct: pctOf(inet, ival),
      added: num(ir.new), closed: num(ir.closed) } : null;
    const fn = num(nr && nr.funds), fb = num(nr && nr.funds_b), fnet = num(nr && nr.net), fvb = num(nr && nr.val_b);
    const funds = nr && fn != null ? { n: fn, before: fb, dn: fb != null ? fn - fb : null, net: fnet, netPct: pctOf(fnet, fvb) } : null;
    rows.push({
      t, name: str((e && e.n) || (ir && ir.n) || (nr && nr.n)) || t, bench: t === BENCH,
      flow: e ? { w1: num(e.w1), w5: num(e.w5), w20: num(e.w20), w60: num(e.w60), p20: num(e.p20), aum: num(e.aum) } : null,
      smart: e && num(e.score) != null ? { score: num(e.score), verdict: str(e.verdict) } : null,
      inst, funds, stance: holderStance(inst, funds),
    });
  }
  if (!rows.length) return null;
  const nperiod = docs && docs.nport && docs.nport.period;
  return {
    flowsAsOf: str(docs && docs.etfs && docs.etfs.as_of),
    instPeriod: str(docs && docs.inst && docs.inst.period), instPrior: str(docs && docs.inst && docs.inst.prior),
    nportReport: str(nperiod && typeof nperiod === 'object' ? nperiod.newest_report : nperiod),
    spans: MONEY_SPANS.map(x => Object.assign({}, x)), rows,
  };
}

// SPY stays first; the sector funds follow, biggest money in (or 13F net buying) first, no figure last.
function rankMoney(rows, span) {
  const val = (r) => (span === 'inst' ? (r.inst ? r.inst.net : null) : (r.flow ? r.flow[span] : null));
  const bench = rows.filter(r => r.bench), rest = rows.filter(r => !r.bench);
  const has = rest.filter(r => val(r) != null).sort((a, b) => val(b) - val(a));
  return bench.concat(has, rest.filter(r => val(r) == null));
}

class SectorBoard {
  constructor({ fetchDoc, onChange, log, now }) {
    this.fetchDoc = fetchDoc;
    this.onChange = onChange || (() => {});
    this.log = log || (() => {});
    this.now = now || (() => Date.now());
    this.current = null;
    this.timer = null;
    this.holders = null;
    this.holdersAt = 0;
  }
  state() { return this.current; }
  start() { this.refresh().catch(() => {}); this.timer = setInterval(() => this.refresh().catch(() => {}), REFRESH_MS); }
  stop() { if (this.timer) clearInterval(this.timer); this.timer = null; }
  async readHolders() {
    if (this.holders && this.now() - this.holdersAt < HOLDER_MS) return this.holders;
    const [inst, nport] = await Promise.all([this.fetchDoc(MONEY_DOCS.inst).catch(() => null), this.fetchDoc(MONEY_DOCS.nport).catch(() => null)]);
    if (inst || nport) { this.holders = { inst, nport }; this.holdersAt = this.now(); }
    return this.holders || {};
  }
  async refresh() {
    const [doc, etfs, holders] = await Promise.all([this.fetchDoc(DOC), this.fetchDoc(MONEY_DOCS.etfs).catch(() => null), this.readHolders().catch(() => ({}))]);
    const built = buildSectors(doc);
    const money = buildSectorMoney({ etfs, inst: holders.inst, nport: holders.nport }, built ? built.rows.map(r => r.t) : null);
    if (!built && !money) { this.log('sectors: no document'); return this.current; }
    const next = built || { asOf: '', generatedAt: '', spans: SPANS.map(({ id, label, words }) => ({ id, label, words })), rows: [], href: PAGE };
    next.money = money;
    next.at = this.now();
    this.current = next;
    this.onChange(next);
    return next;
  }
}

module.exports = { SectorBoard, buildSectors, rankSectors, buildSectorMoney, rankMoney, holderStance, SPANS, MONEY_SPANS, MONEY_DOCS, DOC, PAGE };
