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

class SectorBoard {
  constructor({ fetchDoc, onChange, log, now }) {
    this.fetchDoc = fetchDoc;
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
    const next = buildSectors(doc);
    if (!next) { this.log('sectors: no document'); return this.current; }
    next.at = this.now();
    this.current = next;
    this.onChange(next);
    return next;
  }
}

module.exports = { SectorBoard, buildSectors, rankSectors, SPANS, DOC, PAGE };
