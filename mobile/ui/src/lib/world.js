// The world's stock markets out of the Global Markets desk's document: what mv_world.py builds every evening, done on the phone from the
// desk itself, which is written a few minutes after that engine has run. Pure, tested in test/world.test.mjs against mv_world.py's own answer.
export const DESK = 'data/global-markets-desk.json';
const WIN = ['1D', '1W', '1M', '3M', '6M', 'YTD', '1Y'];
const REGION = { na: 'North America', latam: 'Latin America', eur: 'Europe', apac: 'Asia Pacific', mea: 'Middle East, Africa' };
const r = (v, n = 2) => (typeof v === 'number' && Number.isFinite(v) ? +v.toFixed(n) : null);
const moved = (l) => (l || []).slice(0, 4).map((x) => [x.s, x.n, r(x.r, 1)]);
const spans = (o) => WIN.map((w) => r((o || {})[w]));

export function build(doc) {
  const rows = [];
  for (const c of (doc && doc.countries) || []) {
    const s = c.stock, b = c.bond || {}, k = c.cds || {}; if (!s || !s.usd) continue;
    const z = (s.spark || []).filter(Boolean), lead = (c.leaders || {}).lead || {}, w = c.why || {};
    const row = { i: c.iso3, n: c.name, g: REGION[c.region] || 'Other', s: s.sym ?? null, x: s.name ?? null, fund: s.basis === 'fund', d: s.date ?? null, st: s.state ?? null, em: c.tier ?? null,
      l: spans(s.loc || s.usd), u: spans(s.usd), hi: r(s.under_high, 1), sp: z.length > 10 ? z.filter((_, i) => i % 2 === 0).map((x) => r((100 * x) / z[0], 1)) : [] };
    if (b.y10 != null && !b.late) { row.y10 = r(b.y10); row.y10m = r((b.chg || {})['1M'], 0); }
    if (k.bp != null && !k.late) { row.cds = r(k.bp, 0); row.cdsm = r((k.chg || {})['1M'], 0); }
    if (b.rating) row.rate = b.rating;
    row.why = {}; row.lead = {};
    for (const a of ['1D', '1M']) { const t = (w[a] || {}).first; if (t) row.why[a] = t.slice(0, 260); if (lead[a]) row.lead[a] = [moved(lead[a].up), moved(lead[a].down)]; }
    rows.push(row);
  }
  if (rows.length < 30 || !rows.some((x) => x.i === 'USA')) return null;
  return { d: (doc.as_of || {}).stocks, win: WIN, world: spans((doc.world || {}).usd), rows, sides: (doc.benchmarks || []).filter((b) => b.usd).map((b) => [b.name, ...spans(b.usd)]), regions: (doc.regions || []).map((g) => [REGION[g.id] || g.name, g.n, ...spans(g.avg)]) };
}
