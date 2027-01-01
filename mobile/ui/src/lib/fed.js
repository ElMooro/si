// The words and sums of the repo market, the Fed's lending, its buying and what it owns (data/moves/fedrepo.json, fedlend.json, fedbuy.json,
// held.json, rolled.json and fed/, held/: aws/shared/phone_fed.py and aws/lambdas/justhodl-moves/source/mv_rolled.py). Billions of dollars.
// Pure, tested in test/fed.test.mjs.
import { billions } from './cash.js';

export const REPO = 'data/moves/fedrepo.json', LEND = 'data/moves/fedlend.json', BUY = 'data/moves/fedbuy.json', HELD = 'data/moves/held.json', ROLLED = 'data/moves/rolled.json';
export const line = (id) => `data/moves/fed/${id}.json`, part = (id) => `data/moves/held/${id}.json`;
const num = (v) => (typeof v === 'number' && isFinite(v) ? v : null), D = (d, o) => new Date((d.length === 7 ? d + '-15' : d) + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', ...o });
export const bil = (v) => (num(v) == null ? '–' : Math.abs(v) < 0.0005 ? '$0' : billions(v));
export const tiny = (v) => { if (num(v) == null) return '–'; const a = Math.abs(v), s = v < 0 ? '−' : ''; return a < 0.0005 ? '$0' : a >= 1000 ? `${s}$${(a / 1000).toFixed(2)} T` : a >= 1 ? `${s}$${a >= 100 ? Math.round(a) : a.toFixed(1)} B` : `${s}$${Math.round(a * 1000)} M`; };
export const moved = (v) => (num(v) == null ? '–' : Math.abs(v) < 0.0005 ? 'no change' : (v > 0 ? '+' : '') + tiny(v));
export const short = (d) => (d ? D(d, { month: 'short', day: 'numeric' }) : ''), full = (d) => (d ? D(d, { month: 'short', day: 'numeric', year: 'numeric' }) : ''), named = (d) => (d ? D(d, { weekday: 'long', month: 'short', day: 'numeric' }) : ''), month = (d) => (d ? D(d, { month: 'long', year: 'numeric' }) : '');
// "Dec 31" for a day of the last months, "Dec 31, 2025" for an older one.
export const when = (d, now) => (now && Date.parse(now) - Date.parse(d) > 200 * 864e5 ? full(d) : short(d));
export const points = (v, plus = true) => (num(v) == null ? '–' : Math.abs(v) < 0.5 ? '0.00' : `${v < 0 ? '−' : plus ? '+' : ''}${(Math.abs(v) / 100).toFixed(2)}`);

// A weekly line of the file, as dated points; on a year: the difference from 52 weeks before.
export function weekly(l, year) {
  const a = Date.parse(l.from + 'T12:00:00Z'), day = (i) => new Date(a + i * 7 * 864e5).toISOString().slice(0, 10);
  const end = l.last, at = (i) => { const d = day(i); return end && d > end ? end : d; };      // the running week ends on its last day known
  return l.v.map((v, i) => [at(i), year ? (i < 52 || v == null || l.v[i - 52] == null ? null : +(v - l.v[i - 52]).toFixed(2)) : v]).filter((x) => x[1] != null);
}
// Month ends of what the Fed owns, [first month, [value, ...]].
export function monthly(h, year) {
  let [y, m] = h[0].split('-').map(Number); const out = [];
  h[1].forEach((v, i) => { const was = year ? h[1][i - 12] : 0; if (v != null && was != null) out.push([`${y}-${String(m).padStart(2, '0')}-28`, +(v - was).toFixed(2)]); m += 1; if (m > 12) { m = 1; y += 1; } });
  return out;
}

/* repo */
export const mid = (d) => d.fan.map((x, i) => [x[0], Math.round((x[3] - (d.high[i][1] - 0.125)) * 1000) / 10]);      // hundredths of a point over the middle of the Fed's range
export function repoSaid(d) {
  const last = d.year[d.year.length - 1], day = named(d.d);
  if (d.spike) return `Spike. Overnight cash cost ${d.rate.toFixed(2)}% on ${day}, ${points(d.over, false)} points more than its usual distance from the Fed’s target.`;
  return `Overnight cash cost ${d.rate.toFixed(2)}% on ${day}. That is no spike${last ? `: the last one was on ${short(last[0])}, at ${last[1].toFixed(2)}%` : ''}.`;
}
export const WHY = { 'year end': 'Year end, when banks shrink their books', 'quarter end': 'Quarter end, when banks shrink their books', 'month end': 'Month end', 'start of the year': 'First days of the year', 'start of the quarter': 'First days of the quarter', 'start of the month': 'First days of the month, when new notes are paid for', 'middle of the month': 'Mid-month, when taxes and new notes are paid for', '': 'No usual reason in the calendar' };
export const unit = (u, v) => (u === 'bp' ? `${points(v)}` : tiny(v));

/* lending */
const KINDS = { T: 'Treasuries', M: 'mortgage bonds', A: 'agency debt' };
export const behind = (by) => { const l = Object.entries(by || {}).filter((x) => x[1] >= 0.0005).sort((a, b) => b[1] - a[1]).map(([k, v]) => `${bil(v)} of ${KINDS[k] || 'other bonds'}`); return l.length ? `Against ${l.join(' and ')}` : ''; };
export const nights = (a, z) => Math.max(1, Math.round((Date.parse(z) - Date.parse(a)) / 864e5));
export function owed(d) {
  const rows = [
    { k: 'repo', n: 'Repo loans', v: d.repo.now || 0, d: d.repo.day.d, sub: `Overnight, against bonds. Last ${short(d.repo.day.d)}` },
    { k: 'window', n: 'Discount window', v: d.window.bn, d: d.window.d, sub: `Banks’ last resort. Week to ${short(d.window.d)}` },
    { k: 'swaps', n: 'Dollar swaps', v: d.swaps.now || 0, d: d.swaps.d, sub: 'To other central banks' },
    { k: 'rescue', n: 'Emergency programs', v: d.rescue.bn, d: d.rescue.d, sub: `2008, 2020 and 2023. Week to ${short(d.rescue.d)}` }].sort((a, b) => b.v - a.v);
  return { rows, sum: rows.reduce((s, r) => s + r.v, 0) };
}
export function lendSaid(d) {
  const o = owed(d), two = o.rows.filter((r) => r.v >= 0.5).slice(0, 2), name = { repo: 'in repo', window: 'at the discount window', swaps: 'in swaps', rescue: 'in emergency programs' };
  return o.sum < 0.5 ? 'The Fed has next to nothing lent out now.' : `The Fed has ${bil(o.sum)} lent out now: ${two.map((r) => `${bil(r.v)} ${name[r.k]}`).join(' and ')}.`;
}
export const SPAN = { week: 'This week', month: 'This month', year: 'This year', y1: 'Last 12 months' };
export const since = (x, all) => SPAN[x[0]] || `Since ${month(all || x[1])}`;
export function windowSaid(w) {
  const m = w.most_since; return `Banks owed ${bil(w.bn)} on ${named(w.d)}, ${Math.abs(w.w1) < 0.05 ? 'about the same as' : `${bil(Math.abs(w.w1))} ${w.w1 > 0 ? 'more' : 'less'} than`} the week before${m && Date.parse(w.d) - Date.parse(m) > 180 * 864e5 ? `, and the most since ${month(m)}` : ''}.`;
}

export const wave = (x) => { const a = month(x.from), z = month(x.to); return x.weeks < 2 ? full(x.d) : a === z ? a : `${a} to ${z}`; };

/* buying */
export function buySaid(b) {
  const l = b.last, n = (b.plan.rows || []).find((r) => r[2] === 'next'), what = l.ops && l.ops.every((o) => o.k === 'bill') ? ' of bills' : '';
  return `The Fed last bought on ${named(l.d)}: ${bil(l.bought)}${what}.${n ? ` The next is on ${named(n[0])}, up to ${bil(n[1])}.` : ''}`;
}
export const spans = (b) => b.totals.filter((t) => t.ops > 0 && t.id !== 'y1' || t.id === 'y1' && !b.totals.some((x) => x.id === 'ytd' && x.bought === t.bought)).map((t) => ({ id: t.id, n: t.id === 'all' ? `Since ${month(t.from)}` : t.id === 'rmp2' ? `Since ${month(t.from)}, when it began again` : t.id === 'period' ? `This plan, since ${short(t.from)}` : t.n, v: t.bought, ops: t.ops, sold: t.sold }));
export const sector = (t) => String(t || '').replace(/^Bill (\d+) to (\d+) months$/, 'Bills due in $1 to $2 months');
export const WEEK = { w1: 'A week', w4: '4 weeks', w13: '13 weeks', ytd: 'This year', w52: 'A year', w260: '5 years' };
