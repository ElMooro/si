// The words and figures of the Numbers screen (data/moves/board.json, from aws/lambdas/justhodl-moves/source/mv_board.py). Pure,
// tested in test/screens.test.mjs.
export const DOC = 'data/moves/board.json', LONG = 'data/moves/board-history.json';
const fix = (v, d) => (+Math.abs(v).toFixed(d)).toLocaleString('en-US', { minimumFractionDigits: d, maximumFractionDigits: d });
const minus = (v, d) => (v < 0 && +Math.abs(v).toFixed(d) !== 0 ? '−' : '');
const UNIT = { $T: ['$', ' T'], $bn: ['$', ' B'], K: ['', 'K'], x: ['', '×'], '%': ['', '%'] };
const wrap = (u) => UNIT[u] || ['', u || ''];
export function show(v, r) { if (v == null) return '–'; const [a, b] = wrap(r.u); return `${minus(v, r.dec)}${a}${fix(v, r.dec)}${r.u && r.u.startsWith(' of') ? '' : b}`; }
// A change is said in the unit of the reading, with one more figure where the last one would hide it.
export function moved(v, r) {
  if (v == null) return ''; const d = +Math.abs(v).toFixed(r.dec) === 0 && v !== 0 ? r.dec + 1 : r.dec, [a, b] = wrap(r.u), points = r.u === '%' ? '' : b;
  if (+Math.abs(v).toFixed(d) === 0) return 'no change'; return `${v < 0 ? '−' : '+'}${r.u === '$T' && Math.abs(v) < 0.1 ? `$${Math.round(Math.abs(v) * 1000)} B` : `${a}${fix(v, d)}${r.u && r.u.startsWith(' of') ? '' : points}`}`;
}
export const year = (r) => (r.yr == null ? '' : r.yk === 'pct' ? `${r.yr < 0 ? '−' : '+'}${Math.abs(r.yr).toFixed(1)}%` : moved(r.yr, r));
// Good or bad for stocks and the economy, or neither.
export const tone = (v, r) => (!v || !r.side ? '' : (v > 0) === (r.side > 0) ? 'up' : 'dn');
const M = (d, o) => new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', ...o }), days = (a, b) => (Date.parse(b) - Date.parse(a)) / 864e5;
export const span = (r) => (r.s === 'q' ? 'on the quarter' : r.s === 'm' ? (days(r.was, r.d) > 45 ? `since ${M(r.was, { month: 'short' })}` : 'on the month') : days(r.was, r.d) > 12 ? `since ${M(r.was, { month: 'short', day: 'numeric' })}` : 'on the week');
// A daily reading that is a day or more behind the newest one says its day: FRED has the VIX a day after the market page.
export const late = (r, l) => (r.s === 'd' && l.some((x) => x.s === 'd' && x.d > r.d) ? `${M(r.d, { month: 'short', day: 'numeric' })}, ` : '');
export const when = (r) => (r.s === 'q' ? `Quarter from ${M(r.d, { month: 'long', year: 'numeric' })}` : r.s === 'm' && r.d.endsWith('-01') ? M(r.d, { month: 'long', year: 'numeric' }) : M(r.d, { month: 'long', day: 'numeric', year: 'numeric' }));
// Where today's reading stands among all its own since the record began.
export const place = (r) => (r.rank == null ? '' : r.rank >= 99 ? `Among the highest since ${r.from}` : r.rank <= 1 ? `Among the lowest since ${r.from}` : r.rank >= 50 ? `Higher than ${r.rank}% of its readings since ${r.from}` : `Lower than ${100 - r.rank}% of its readings since ${r.from}`);
// The long line, one reading a month: [["1996-01-28", 5.2], ...]; year = each against the same month a year before.
export function long(s, asYear, r) {
  if (!s) return []; let [y, m] = s[0].split('-').map(Number); const all = s[1].map((v) => { const d = `${y}-${String(m).padStart(2, '0')}-28`; if (++m > 12) { m = 1; y++; } return [d, v]; });
  const l = (asYear ? all.map(([d, v], i) => { const p = i >= 12 ? all[i - 12][1] : null; return [d, v == null || p == null || (r.yk === 'pct' && !p) ? null : r.yk === 'pct' ? (v / p - 1) * 100 : v - p]; }) : all).filter((x) => x[1] != null);
  // The line ends on the figure above it, which is counted from the day, not from the month.
  if (asYear && l.length && r.yr != null) l[l.length - 1] = [l[l.length - 1][0], r.yr];
  return l;
}
// The few that lead the screen, in this order when they are there.
export const LEAD = ['crisis', 'vix', 'y10', 'cpi', 'hy', 'netliq', 'un', 'pe'];
