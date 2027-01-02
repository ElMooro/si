// Money markets on the phone (Khalid, 2027-01-01: "build an engine and page that track money markets. And have that in my desktop app and
// phone app"): reads what the page's own run writes for the phone (data/money-markets/phone.json, scripts/money_markets) and one line a file
// (data/money-markets/h/<id>.json). Pure, tested in test/mmkt.test.mjs.
import { pct } from './fmt.js';
import { moved, points, tiny, when } from './fed.js';
export const DOC = 'data/money-markets/phone.json', line = (id) => `data/money-markets/h/${id}.json`;
const num = (v) => (typeof v === 'number' && isFinite(v) ? v : null), OWN = new Set(['rrp', 'fedrepo', 'window', 'swaps', 's_window', 's_fedrepo', 's_swaps']);      // stand near zero: their change is in dollars
export const SHORT = { repo: 'Overnight repo', ff: 'Fed funds', b4: '4-week bill', b13: '3-month bill', fin90: 'Bank paper, 90 days', a230: 'Second-tier paper, 30 days', mmf: 'In money funds', yg: 'Money funds earn', res: 'Bank reserves', rrp: 'Reverse repo', window: 'Discount window', cpout: 'Commercial paper' };
export const show = (v, u) => (num(v) == null ? '–' : u === '%' ? `${v < 0 ? '−' : ''}${Math.abs(v).toFixed(2)}%` : u === 'bp' ? `${points(v, false)} points` : tiny(v));
// A change as it is meant: points for a rate, dollars for what can be near zero, percent for the other amounts.
export const change = (v, t) => (num(v) == null ? '' : t.u === '%' ? (Math.abs(v) < 0.005 ? 'no change' : `${v < 0 ? '−' : '+'}${Math.abs(v).toFixed(2)} points`) : OWN.has(t.id) ? moved(v) : Math.abs(v) < 0.05 ? 'no change' : pct(v, 1));
export const sub = (t, now) => [when(t.d, now), change(t.y1, t) ? `${change(t.y1, t).replace(' points', '')} on a year` : ''].filter(Boolean).join(', ');
export const TERM = { 1: 'Overnight', 7: '1 week', 15: '15 days', 28: '4 weeks', 30: '30 days', 42: '6 weeks', 56: '8 weeks', 60: '60 days', 90: '90 days', 91: '3 months', 119: '4 months', 182: '6 months', 364: '1 year' };
export const terms = (l) => l.x.map((x, i) => ({ x, n: TERM[x] || `${x} days`, v: num(l.now[i]), y: num(l.now[i]) != null && num(l.y1[i]) != null ? +(l.now[i] - l.y1[i]).toFixed(2) : null })).filter((t) => t.v != null);
export const signs = (d) => d.signs.filter((s) => !s.ended).sort((a, b) => b.l - a.l);
export const LEVEL = ['Usual', 'Raised', 'High', 'Extreme'];
export const signSub = (s) => `${show(s.v, s.u)}, usual ${show(s.usual, s.u)}`;
export const CRISIS = [['1998', '1998, Russia and the LTCM fund'], ['2008', '2007 to 2009, the financial crisis'], ['2019', 'September 2019, repo ran short of cash'], ['2020', '2020, the Covid crash']];
export const TOLD = { before: ['Warned before', 'up'], with: ['Lit as it began', 'flat'], after: ['Lit too late', 'dn'], silent: ['Stayed quiet', 'dn'], none: ['No record yet', 'mut'] };
// How many of the four crises it warned of, in words.
export const record = (s) => { const c = CRISIS.map(([k]) => (s.crises || {})[k]), had = c.filter((x) => x && x !== 'none').length, b = c.filter((x) => x === 'before').length; return had ? `Warned before ${b} of ${had} crises` : ''; };
// A whole line: days as steps since 1970. Long ones keep the last reading of a week; `year` = the change on a year in its own way.
export function long(h, { year = false, from = '1900-01-01' } = {}) {
  let t = 0; const P = h.t.map((s, i) => [(t += s), h.v[i]]).filter((p) => num(p[1]) != null), day = (n) => new Date(n * 864e5).toISOString().slice(0, 10), rate = h.u !== '$bn', own = OWN.has(h.id);
  let j = 0; const V = !year ? P : P.map(([n, v]) => { while (j + 1 < P.length && P[j + 1][0] <= n - 365) j++; const b = P[j]; if (b[0] > n - 365 || n - 365 - b[0] > 45) return null; return [n, rate || own ? +(v - b[1]).toFixed(3) : b[1] ? +(100 * (v / b[1] - 1)).toFixed(2) : null]; }).filter((p) => p && num(p[1]) != null);
  const A = V.filter((p) => day(p[0]) >= from), thin = A.length > 1100 ? A.filter((p, i) => i === A.length - 1 || Math.floor((p[0] + 3) / 7) !== Math.floor((A[i + 1][0] + 3) / 7)) : A;
  return thin.map((p) => [day(p[0]), p[1]]);
}
export const yearSay = (h) => (v) => (h.u === '%' || h.u === 'bp' ? (h.u === 'bp' ? `${points(v)} points` : `${v < 0 ? '−' : '+'}${Math.abs(v).toFixed(2)} points`) : OWN.has(h.id) ? moved(v) : pct(v, 1));
export const SPANS = [['1Y', 1], ['5Y', 5], ['Since 1996', 0]];
export const since = (k, end) => (k === '1Y' || k === '5Y' ? `${+end.slice(0, 4) - (k === '1Y' ? 1 : 5)}${end.slice(4)}` : '1996-01-01');
// Overnight cash inside the Fed's range: each rate and where it stands from the bottom (0) to the top (100) of the picture.
export const BAND = [['dear', 'The last in line'], ['repo', 'Overnight repo'], ['iorb', 'What the Fed pays banks'], ['ff', 'Fed funds'], ['rrpr', 'What the Fed pays money funds']];
export function band(b) { const l = BAND.map(([k, n]) => [k, n, num(b[k])]).filter((x) => x[2] != null), lo = Math.min(b.bot, ...l.map((x) => x[2])) - 0.03, hi = Math.max(b.top, ...l.map((x) => x[2])) + 0.03, at = (v) => +((100 * (v - lo)) / (hi - lo)).toFixed(1); return { from: at(b.bot), to: at(b.top), dots: l.map((x) => ({ k: x[0], n: x[1], v: x[2], at: at(x[2]), over: x[2] > b.top })) }; }
export const spikes = (d) => d.spikes.map((x) => ({ ...x, sub: [when(x.d, d.as_of), x.turn || '', `usual ${show(x.usual, x.u)}`].filter(Boolean).join(', ') }));
export const months = (d) => d.months.m.map((m, i) => [`${m}-15`, d.months.lit[i]]);
export const worst = (d) => { const i = d.months.lit.indexOf(Math.max(...d.months.lit)), m = d.months.m[i]; return `The most ever was ${d.months.lit[i]} of ${d.months.n[i]}, in ${new Date(m + '-15T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', month: 'long', year: 'numeric' })}.`; };
export const abroad = (d) => d.abroad.map((r) => ({ ...r, v: num(r.m3) ?? num(r.over), what: num(r.m3) != null ? '3 months' : 'overnight' })).filter((r) => r.v != null);
