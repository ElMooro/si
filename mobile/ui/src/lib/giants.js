// Fallen giants: every S&P 500 company's fall from its highest price and its distance from its lowest (Khalid, 2027-01-01). Pure, tested in
// test/giants.test.mjs. The engine's own document (data/fallen-giants.json) and its own order: the 200 largest first, the deepest fall on top.
import { big, pct } from './fmt.js';
export const DOC = 'data/fallen-giants.json', file = (t) => `data/fallen-giants/t/${t === SP ? '_SPX' : t}.json`, RECORD = 'data/fallen-giants/record.json';
export const SP = 'S&P 500';
const ok = (v) => typeof v === 'number' && isFinite(v);
const D = (d, o) => new Date(d + 'T12:00:00Z').toLocaleDateString('en-US', { timeZone: 'UTC', ...o });
export const day = (d) => (d ? D(d, { month: 'short', day: 'numeric', year: 'numeric' }) : ''), month = (d) => (d ? D(d, { month: 'short', year: 'numeric' }) : ''), near = (d) => (d ? D(d, { month: 'short', day: 'numeric' }) : '');
export const brief = (n) => String(n || '').replace(/,? (Inc|Corp|Corporation|Incorporated|Company|Co|plc|Ltd|Limited|N\.V|S\.A)\.?$/i, '').replace(/^The /, '');
// A company with two classes of shares stands once.
export const rows = (d) => { const seen = new Set(); return d.rows.map((a) => Object.fromEntries(d.cols.map((k, i) => [k, a[i]]))).filter((r) => !seen.has(r.name) && seen.add(r.name)).map((r) => ({ ...r, name: brief(r.name) })); };
// key: [name, kind of figure, the low end first?]
export const M = {
  dn: ['Fall from its highest price', 'pct', 1], up_low: ['Distance from its lowest price', 'up', 1], lost: ['Value lost since the high', 'usd', 0], dn52: ['Fall from its one-year high', 'pct', 1], cap: ['Market value', 'usd', 0],
  sq: ['Weekly Bollinger squeeze', 'sq', 0], db: ['Weekly double bottom', 'db', 0], ma_gap: ['Against its 250-week average', 'pct', 1], ma_w: ['Weeks under that average', 'int', 0], rsi: ['Weekly RSI', 'int', 1],
  pe: ['P/E', 'x1', 1], fpe: ['Forward P/E', 'x1', 1], peg: ['PEG', 'x2', 1], ps: ['P/S', 'x2', 1], pb: ['P/B', 'x2', 1], eve: ['EV/EBITDA', 'x1', 1], fcfy: ['Free cash flow yield', 'part', 0], dy: ['Dividend yield', 'part', 0],
  ord: ['Orders on a year', 'pct', 0], sy: ['Sales on a year', 'pct', 0], sq_y: ['Sales, newest quarter', 'pct', 0], sg: ['Sales growth expected', 'pct', 0], eq_y: ['Profit a share, newest quarter', 'pct', 0], ey: ['Profit a share on a year', 'pct', 0], eg: ['Profit growth expected', 'pct', 0], fy: ['Free cash flow on a year', 'pct', 0],
  om: ['Operating margin', 'part', 0], roe: ['Return on equity', 'part', 0], roic: ['Return on invested capital', 'part', 0], nde: ['Net debt to EBITDA', 'x1', 0], z: ['Altman Z', 'x1', 1], f: ['Piotroski F', 'int', 1], sh: ['Share count on a year', 'pct', 1], short: ['Sold short', 'part', 0],
  w1: ['Change in a week', 'pct', 1], m1: ['Change in a month', 'pct', 1], ytd: ['Change this year', 'pct', 1], y1: ['Change in a year', 'pct', 1], y5: ['Change in five years', 'pct', 1]
};
export const GROUPS = [['What it costs', 'cap pe fpe peg ps pb eve fcfy dy'], ['Orders and growth', 'ord sq_y sy sg eq_y ey eg fy'], ['Quality and debt', 'om roe roic nde z f sh short'], ['How it moved', 'w1 m1 ytd y1 y5 dn52 rsi']].map(([n, k]) => [n, k.split(' ')]);
export const SIZES = [[50, '50 largest'], [100, '100 largest'], [200, '200 largest'], [0, 'All companies']];
const under = (r) => ok(r.ma_gap) && r.ma_gap < 0;
export const ONLY = [['', 'All'], ['d30', 'Down 30%'], ['d50', 'Down by half'], ['sq', 'In a squeeze'], ['db', 'Double bottom'], ['ma', 'Under the average'], ['two', 'Two signals']];
const TEST = { '': () => true, d30: (r) => r.dn <= -30, d50: (r) => r.dn <= -50, sq: (r) => r.sq === 1, db: (r) => r.db > 0, ma: under, two: (r) => (r.sq === 1 || r.sq === 2) + (r.db > 0) + under(r) >= 2 };
export const pick = (l, size, only) => { const a = l.filter((r) => r.t !== SP).sort((x, y) => (y.cap || 0) - (x.cap || 0)); return (size ? a.slice(0, size) : a).filter(TEST[only] || TEST['']); };
const at = (d) => Math.round(Date.parse(d || '2000-01-01') / 864e5);
export const val = (r, k) => { const v = r[k], f = M[k][1]; return f === 'sq' ? (v ? (v === 1 ? 3 : v === 2 ? 2 : 1) * 1e6 + at(r.sq_d) : null) : f === 'db' ? (v ? v * 1e6 + at(r.db_d) : null) : ok(v) ? v : null; };
// Those without the figure go last, whichever way it is sorted.
export const order = (l, k, low) => [...l].sort((a, b) => { const x = val(a, k), y = val(b, k); return x == null || y == null ? (x == null) - (y == null) || (b.cap || 0) - (a.cap || 0) : (low ? x - y : y - x) || (b.cap || 0) - (a.cap || 0); });
const num = (v, d) => (v < 0 ? '−' : '') + Math.abs(v).toLocaleString('en-US', { minimumFractionDigits: Math.abs(v) >= 1000 ? 0 : d, maximumFractionDigits: Math.abs(v) >= 1000 ? 0 : d });
export const times = (v) => (v >= 900 ? `${num(1 + v / 100, v < 9900 ? 1 : 0)} times` : pct(v, Math.abs(v) < 99.5 ? 1 : 0));
export function say(r, k) {
  const v = r[k], f = M[k][1]; if (f === 'sq') return v === 1 ? 'In a squeeze' : v === 2 ? 'Broke up' : v === 3 ? 'Broke down' : 'No'; if (f === 'db') return v === 1 ? 'Forming' : v === 2 ? 'Finished' : 'No'; if (!ok(v)) return '–';
  return f === 'usd' ? big(v, '$') : f === 'up' ? times(v) : f === 'pct' ? pct(v, Math.abs(v) < 99.5 ? 1 : 0) : f === 'part' ? pct(v, 1, false) : f === 'x2' ? num(v, 2) : f === 'x1' ? num(v, 1) : num(v, 0);
}
export const hue = (r, k) => { const v = r[k], f = M[k][1]; return f === 'sq' ? (v === 2 ? 'up' : v === 3 ? 'dn' : '') : f === 'db' ? (v === 2 ? 'up' : '') : (f === 'pct' || f === 'part') && ok(v) && k !== 'sh' ? (v < 0 ? 'dn' : f === 'pct' && v > 0 ? 'up' : '') : ''; };
// What stands under a name in the list: where it is, without saying the ranked figure twice.
export const sub = (r, k) => [r.t === SP ? '' : r.t, k === 'dn' ? (ok(r.up_low) ? `${times(r.up_low)}${r.up_low >= 900 ? '' : ' over'} its low` : '') : k === 'up_low' ? `low in ${month(r.low_d)}` : k === 'sq' && r.sq ? `since ${near(r.sq_d)}` : k === 'db' && r.db ? `since ${near(r.db_d)}` : `${pct(r.dn, 0)} from its high`].filter(Boolean).join(', ');
export const signs = (r) => [r.sq === 1 ? 'Squeeze' : r.sq === 2 ? 'Squeeze broke up' : r.sq === 3 ? 'Squeeze broke down' : '', r.db === 1 ? 'Double bottom forming' : r.db === 2 ? 'Double bottom finished' : '', under(r) ? 'Under 250-week average' : ''].filter(Boolean);
export function head(l, sp, size) {
  const a = order(l, 'dn', true), n = l.filter(TEST.d30).length, m = l.filter(under).length; if (!a.length) return '';
  return `${n} of the ${size ? `${size} largest companies` : `${l.length} companies`} are down 30% or more from their highest price. ${a[0].name} fell the most, ${Math.abs(a[0].dn).toFixed(0)}%. ${m} trade under their 250-week average.`;
}
export const WORD = { sq_on: 'Weekly squeeze started', sq_up: 'Weekly squeeze broke up', sq_dn: 'Weekly squeeze broke down', dq_on: 'Daily squeeze started', dq_up: 'Daily squeeze broke up', dq_dn: 'Daily squeeze broke down', db_form: 'Weekly double bottom forming', db_done: 'Weekly double bottom finished', ma_dn: 'Fell under its 250-week average', ma_up: 'Back over its 250-week average', low5: 'New five-year low', fall20: 'Down 20% from its high', fall30: 'Down 30% from its high', fall40: 'Down 40% from its high', fall50: 'Down 50% from its high', fall60: 'Down 60% from its high', fall70: 'Down 70% from its high' };
export const side = (k) => (/_up$|db_done/.test(k) ? 'up' : /_dn$|low5|fall/.test(k) ? 'dn' : '');
// The newest weekly signals: one line a company, the largest first within a day; daily squeezes come and go too often for a phone.
export function fresh(d, l, days = 14) {
  const by = new Map(l.map((r) => [r.t, r])), from = new Date(Date.parse(d.as_of) - days * 864e5).toISOString().slice(0, 10), seen = new Set();
  return d.events.filter((e) => e[0] >= from && by.has(e[1]) && !/^dq/.test(e[2]) && WORD[e[2]]).sort((a, b) => (a[0] < b[0] ? 1 : a[0] > b[0] ? -1 : (by.get(b[1]).cap || 0) - (by.get(a[1]).cap || 0))).filter((e) => !seen.has(e[1]) && seen.add(e[1])).map((e) => ({ r: by.get(e[1]), d: e[0], k: e[2] }));
}
export function words(r, x) {
  const p = (v) => (r.t === SP ? '' : '$') + num(v, 2), o = [];
  if (r.sq === 1) o.push(`Its weekly bands have been in a squeeze since ${near(r.sq_d)} and have not picked a direction yet.`); else if (r.sq) o.push(`Its weekly squeeze broke ${r.sq === 2 ? 'up' : 'down'} on ${near(r.sq_d)}.`);
  if (r.db === 1) o.push(`A weekly double bottom is forming${x && x.db ? `, with lows around ${near(x.db[0])} and ${near(x.db[1])}` : ''}. It is finished once a week closes over ${p(r.db_line)}, ${Math.abs(r.db_gap).toFixed(1)}% ${r.db_gap < 0 ? 'above' : 'below'} the price now.`); else if (r.db === 2) o.push(`It finished a weekly double bottom around ${near(r.db_d)} by closing over ${p(r.db_line)}. It is now ${pct(r.db_gap, 1)} from there.`);
  if (ok(r.ma_gap)) o.push(r.ma_gap < 0 ? `It trades ${Math.abs(r.ma_gap).toFixed(1)}% under its 250-week average of ${p(r.ma)}, since ${day(r.ma_d)}.` : `It trades ${r.ma_gap.toFixed(1)}% over its 250-week average of ${p(r.ma)}.`);
  return o;
}
// Weekly closes as the price, the distance under the highest price so far, or the change on a year.
export const SPANS = [['1Y', 1], ['5Y', 5], ['10Y', 10], ['All', 99]];
export function long(x, view, span, now) {
  const [w, c] = x.w, n = (SPANS.find((s) => s[0] === span) || SPANS[3])[1], last = Date.parse(w[w.length - 1]), from = last - n * 365.25 * 864e5; let top = 0, j = 0; const o = [];
  for (let i = 0; i < w.length; i++) {
    const t = Date.parse(w[i]), want = t - 365 * 864e5; top = Math.max(top, c[i]); while (j + 1 < i && Date.parse(w[j + 1]) <= want) j++;
    const b = Date.parse(w[j]), v = view === 'price' ? c[i] : view === 'high' ? 100 * (c[i] / top - 1) : i && b <= want && want - b < 15 * 864e5 && c[j] > 0 ? 100 * (c[i] / c[j] - 1) : null;
    if (v != null && t >= from) o.push([w[i], v]);
  }
  if (view === 'high' && now != null && o.length) o[o.length - 1][1] = now;            // the daily high can stand above every weekly close
  return o;
}
// What came after such falls: how many were back at their old high, and what a fall by half led to in each crisis.
export function after(rec) {
  const c = (id, n) => { const x = rec.crises.find((q) => q.id === id), r = x && x.rows.find((q) => q.id === 'fall50'); return r && r.y1 ? { n, ret: r.y1.ret, sp: r.y1.sp, more: (r.worse || {}).more20 } : null; }, held = rec.signals.filter((x) => x.verdict === 'better').length;
  return { back: rec.recovery.map((r) => ({ fall: r.fall, y1: r.y1.back, y5: r.y5.back, n: r.y5.n })), crises: [c('1998', '1998, Russia and LTCM'), c('2008', '2008, the financial crisis'), c('2019', '2019 and 2020, repo and Covid')].filter(Boolean),
    said: held ? `${held} of ${rec.signals.length} signals beat the average company in both halves of history since 1998.` : `None of the ${rec.signals.length} signals beat owning the average S&P 500 company in both halves of history since 1998, so this list finds names worth a look, not buys.` };
}
