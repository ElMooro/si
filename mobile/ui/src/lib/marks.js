// The words and sums of the Markets screen (data/moves/*.json, from aws/lambdas/justhodl-moves: mv_world, mv_assets, mv_credit,
// mv_inflows). Pure, tested in test/markets.test.mjs.
export const WORLD = 'data/moves/world.json', ASSETS = 'data/moves/assets.json', FALL = 'data/moves/fall.json', CREDIT = 'data/moves/credit.json', INFLOWS = 'data/moves/inflows.json', MANAGERS = 'data/moves/managers.json';
export const index = (id) => `data/moves/credit/${id}.json`;
export const SPAN = { '1D': 'on the day', '1W': 'in a week', '1M': 'in a month', '3M': 'in three months', '6M': 'in six months', YTD: 'this year', '1Y': 'in a year', '3Y': 'a year over three years', '5Y': 'a year over five years', '10Y': 'a year over ten years' };
const D = (d, o) => new Date((d.length === 7 ? d + '-15' : d) + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', ...o });
export const dated = (d) => (d ? D(d, { month: 'long', day: 'numeric' }) : '');
export const month = (d) => (d ? D(d, { month: 'long', year: 'numeric' }) : '');
export const short = (d) => (d ? D(d, { month: 'short', day: 'numeric' }) : '');
// What a country's market is measured by, said short.
export const gauge = (x) => String(x || '').replace(/^its (\d+) largest listed companies, by market value$/, 'Its $1 largest companies').replace(/^(\S+) \(US-listed fund, in dollars\)$/, 'US-listed fund $1').replace(' (USD, net return)', '');
const num = (v) => (typeof v === 'number' && isFinite(v) ? v : null);
// Leaders first, what has no figure last; the S&P 500 is taken out to stand above the list.
export const ranked = (l, f) => [...l].sort((a, b) => (num(f(b)) ?? -1e9) - (num(f(a)) ?? -1e9));
export const spx = (l) => l.find((r) => r.s === '^GSPC');
// How long a bar is: the largest moves of the list fill their half, one wild one does not flatten the rest.
export function full(l) { const v = l.map(num).filter((x) => x != null).map(Math.abs).sort((a, b) => a - b); return v.length ? Math.max(v[Math.floor((v.length - 1) * 0.9)], 0.01) : 1; }
export const share = (v, max) => Math.max(1.5, Math.min(50, (Math.abs(v || 0) / max) * 50));
// Dollars that came in or went out, given in millions.
export function money(v, plus = true) {
  if (num(v) == null) return '–';
  const a = Math.abs(v), s = v < 0 ? '−' : plus && v > 0 ? '+' : '';
  return s + (a >= 999500 ? `$${(a / 1e6).toFixed(a >= 1e7 ? 1 : 2)} T` : a >= 999.5 ? `$${(a / 1000).toFixed(a >= 99950 ? 0 : 1)} B` : `$${a >= 10 || a === 0 ? Math.round(a) : a.toFixed(1)} M`);
}
/* the fall */
// What an asset did against the S&P 500 over the same days: up, fell less, fell harder.
export const side = (v, sp) => (num(v) == null ? null : v > 0 ? 'up' : v >= sp ? 'less' : 'more');
export const SIDES = [['up', 'Up while stocks fell'], ['less', 'Fell less than the S&P 500'], ['more', 'Falling harder than the S&P 500']];
export function parts(rows, f, sp) {
  const m = { up: [], less: [], more: [] };
  for (const r of rows) { const k = side(f(r), sp); if (k) m[k].push(r); }
  for (const k of ['up', 'less']) m[k].sort((a, b) => f(b) - f(a));
  m.more.sort((a, b) => f(a) - f(b));
  return m;
}
export const fallSaid = (f) => (f.on ? `The S&P 500 stands ${Math.abs(f.now[2]).toFixed(1)}% under its high of ${dated(f.high[0])}.` : `The S&P 500 stands ${Math.abs(f.now[2]).toFixed(1)}% under its high, so there is no large fall now.`);
/* year by year */
export function winners(rows) {
  const by = new Map();
  for (const r of rows) if (r.y) r.y[1].forEach((v, i) => { if (v != null) { const y = r.y[0] + i; if (!by.has(y)) by.set(y, []); by.get(y).push([r.n, v, r]); } });
  return [...by].filter(([, l]) => l.length >= 5).sort((a, b) => b[0] - a[0]).map(([y, l]) => { l.sort((a, b) => b[1] - a[1]); return { y, n: l.length, best: l[0], worst: l[l.length - 1], sp: l.find((x) => x[2].s === '^GSPC') }; });
}
/* ICE BofA */
export const MEASURES = [['oas', 'Spread'], ['ey', 'Yield'], ['ytw', 'To worst'], ['tr', 'Return']];
export const spread = (v) => (num(v) == null ? '–' : (v / 100).toFixed(2).replace('-', '−'));
export const level = (k, v) => (num(v) == null ? '–' : k === 'oas' ? spread(v) + '%' : k === 'tr' ? `${v < 0 ? '−' : v > 0 ? '+' : ''}${Math.abs(v).toFixed(1)}%` : v.toFixed(2) + '%');
// A change of a yield or a spread, given in hundredths of a point.
export const bp = (v) => (num(v) == null ? '–' : Math.round(v) === 0 ? 'no change' : `${v < 0 ? '−' : '+'}${Math.abs(v / 100).toFixed(2)}`);
// A wider spread is bad for the bonds, a tighter one good.
export const tone = (v, bad = true) => (num(v) == null || Math.round(v) === 0 ? '' : v > 0 === bad ? 'dn' : 'up');
export const SPANS = { d1: 'A day', w1: 'A week', m1: 'A month', m3: '3 months', m6: '6 months', ytd: 'This year', y1: 'A year', y3: '3 years', y5: '5 years' };
export const standing = (r) => (num(r.rank) == null ? '' : r.rank <= 3 ? `Among the tightest since ${r.from}` : r.rank >= 97 ? `Among the widest since ${r.from}` : r.rank < 50 ? `Tighter than ${Math.round(100 - r.rank)}% of its days since ${r.from}` : `Wider than ${Math.round(r.rank)}% of its days since ${r.from}`);
// ["1996-12", [60, null, ...]] as [["1996-12-28", 60], ...]; year = against the same month a year before.
export function months(l, year, pct) {
  if (!l) return [];
  let [y, m] = l[0].split('-').map(Number);
  const all = l[1].map((v) => { const d = `${y}-${String(m).padStart(2, '0')}-28`; if (++m > 12) { m = 1; y++; } return [d, v]; });
  return (year ? all.map(([d, v], i) => { const p = i >= 12 ? all[i - 12][1] : null; return [d, v == null || p == null ? null : pct ? (v / p - 1) * 100 : v - p]; }) : all).filter((x) => x[1] != null);
}
/* futures */
export const stance = (p) => (p == null ? '' : p >= 90 ? 'Crowded long' : p <= 10 ? 'Crowded short' : p >= 65 ? 'Leaning long' : p <= 35 ? 'Leaning short' : 'In the middle');
