// The words and sums of US Treasury yields and auctions (data/moves/yields.json, from mv_yields.py; money.json). Pure, tested in
// test/yields.test.mjs.
import { bp } from './marks.js';

export const YIELDS = 'data/moves/yields.json';
export const SPAN = { '1D': 'on the day', '1W': 'in a week', '1M': 'in a month', '3M': 'in three months', YTD: 'this year', '1Y': 'in a year', '5Y': 'in five years' };
export const rate = (v) => (typeof v === 'number' ? v.toFixed(2) + '%' : '–');
export const gap = (v) => (typeof v === 'number' ? `${v < 0 ? '−' : '+'}${Math.abs(v).toFixed(2)}` : '–');
const of = (l, k) => (l || []).find((r) => r.k === k);
export const find = (d, k) => of(d.rows, k) || of(d.gaps, k) || of(d.real, k) || of(d.hope, k);
// The first lines of the screen: what the 10-year pays, what it did, and how the curve stands.
export function said(d) {
  const t = of(d.rows, '10Y'), m = t && t.ch[2], g = of(d.gaps, '10Y2Y'); if (!t) return '';
  const a = `The 10-year pays ${rate(t.v)}${m == null ? '' : Math.abs(m) < 1 ? ', the same as a month ago' : `, ${(Math.abs(m) / 100).toFixed(2)} ${m > 0 ? 'more' : 'less'} than a month ago`}.`;
  return !g ? a : `${a} ${g.v < 0 ? `The curve is upside down: that is ${Math.abs(g.v).toFixed(2)} less than the 2-year, which has often come before recessions.` : `That is ${g.v.toFixed(2)} more than the 2-year, so the curve slopes up as it usually does.`}`;
}
export const standing = (r) => (r.rank >= 98 ? `Among the highest since ${r.from}` : r.rank <= 2 ? `Among the lowest since ${r.from}` : `Higher than on ${r.rank} of 100 days since ${r.from}`);
// ["1996-01", [5.6, null, ...]] as dated points; year = against the same month a year before.
export function monthly(l, year) {
  if (!l) return [];
  const [y, m] = l[0].split('-').map(Number), v = l[1];
  return v.map((x, i) => { const n = y * 12 + m - 1 + i, p = year ? v[i - 12] : 0; return [`${Math.floor(n / 12)}-${String((n % 12) + 1).padStart(2, '0')}-28`, x == null || p == null ? null : +(x - p).toFixed(2)]; }).filter((x) => x[1] != null);
}
export const daily = (d, k) => d.days.map((x, i) => [x, d.day[k][i]]).filter((x) => x[1] != null);
// Quarters of auctions: [["1996-Q1", bids, dealers, yield], ...]; i picks the measure.
export const WHAT = [['btc', 'Bids'], ['pd', 'Dealers'], ['y', 'Yield']];
export const QSAY = { btc: (v) => `${v.toFixed(2)} bids per dollar`, pd: (v) => `${v.toFixed(0)}% left with dealers`, y: (v) => `${v.toFixed(2)}%` };
export const QYEAR = { btc: (v) => `${gap(v)} bids on a year`, pd: (v) => `${v < 0 ? '−' : '+'}${Math.abs(v).toFixed(0)} points on a year`, y: (v) => `${gap(v)} on a year` };
export function quarters(q, what, year) {
  const i = 1 + WHAT.findIndex((x) => x[0] === what), by = new Map((q || []).map((x) => [x[0], x[i]])), day = (k) => `${k.slice(0, 4)}-${['02', '05', '08', '11'][k.slice(-1) - 1]}-15`;
  return (q || []).map((x) => { const p = year ? by.get(`${x[0].slice(0, 4) - 1}${x[0].slice(4)}`) : 0; return [day(x[0]), x[i] == null || p == null ? null : x[i] - p]; }).filter((x) => x[1] != null);
}
export const move = (v) => bp(v);
