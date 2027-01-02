// What's hot on the phone: reads the one daily list of the system (data/whats-hot.json, justhodl-whats-hot, the same the desktop app shows)
// and ranks nothing itself. Pure, tested in test/hot.test.mjs.
import { num, pct, tone } from './fmt.js';
export const DOC = 'data/whats-hot.json';
export const KINDS = [['themes', 'Themes'], ['etfs', 'ETFs'], ['stocks', 'Stocks']];
export const VIEWS = [['hot', 'Hottest'], ['in', 'Money in'], ['out', 'Money out'], ['said', 'Most mentioned'], ['jump', 'Talk jumped']];
export const SPANS = [['d', '1 day'], ['w', '1 week'], ['m', '1 month']];
const IN = { d: 'the last day', w: 'the last five sessions', m: 'the last 20 sessions' }, M = 'Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec'.split(' ');
const day = (d) => (d ? `${M[+d.slice(5, 7) - 1]} ${+d.slice(8, 10)}` : '');
export const fine = (d) => !!(d && d.hot && d.flows && d.mentions && d.hot.themes && d.hot.themes.length);
// "Netskope, Inc. Class A Common Stock" is Netskope.
export const plain = (s) => String(s || '').replace(/,? (Common Stock|Class [A-C]|American Depositary Shares?|Ordinary Shares?).*$/i, '').replace(/,? (Inc|Incorporated|Corporation|Corp|Company|Ltd|Limited|plc|PBC|N\.V|S\.A|SE|AG|Co|LP)\.?$/i, '').replace(/,$/, '');
const idOf = (r) => r.k || r.t || r.id, norm = (kind) => (r) => ({ ...r, kind, id: idOf(r), name: kind === 'stocks' ? plain(r.name) : r.name });
export const views = (d, kind) => VIEWS.filter(([k]) => !(kind === 'themes' && (k === 'in' || k === 'out')) && (k !== 'jump' || !!kind) && (!kind || list(d, kind, k).length));
export function list(d, kind, k, span = 'w') {
  const l = k === 'hot' ? d.hot[kind] : k === 'said' ? (d.mentions[kind] || {}).top : k === 'jump' ? (d.mentions[kind] || {}).jump : kind === 'themes' ? [] : ((d.flows[kind] || {})[span] || {})[k];
  return (l || []).map(norm(kind));
}
// A stock or fund by its symbol, on whichever list holds it.
export const find = (d, sym) => { const s = sym.replace('-', '.'); for (const kind of ['stocks', 'etfs']) for (const k of ['said', 'jump', 'hot']) { const r = list(d, kind, k).find((x) => x.id === s); if (r) return r; } return null; };
// Six for the first screen: two of each kind, or three funds and three stocks where a theme has no such figure.
export function few(d, k) { const ks = k === 'in' || k === 'out' ? ['etfs', 'stocks'] : ['themes', 'etfs', 'stocks']; return ks.flatMap((x) => list(d, x, k).slice(0, 6 / ks.length)); }
export function spx(d, k, span = 'w') {
  const b = d.bench || {}; if (k === 'said' || k === 'jump') return k === 'said' && d.mentions.sp ? { ...d.mentions.sp, kind: 'etfs', id: 'SPY', spx: true } : null;
  return { ...b, kind: 'etfs', id: 'SPY', spx: true, flow: b['flow_' + span], chg: b[span] };
}
export const cash = (v) => { v = num(v); if (v == null) return '–'; const a = Math.abs(v), t = a >= 9.995e9 ? (a / 1e9).toFixed(1) + 'B' : a >= 9.995e8 ? (a / 1e9).toFixed(2) + 'B' : a >= 1e6 ? Math.round(a / 1e6) + 'M' : Math.round(a / 1e3) + 'K'; return `${v < 0 ? '−' : '+'}$${t}`; };
const money = (r) => num(r.flow) ?? num(r.press);
export const val = (k, r) => (k === 'hot' ? num(r.heat) : k === 'in' || k === 'out' ? money(r) : num(r.n));
export const times = (r) => (r.new ? 'new this week' : num(r.x) == null ? '' : `${r.x >= 9.95 ? Math.round(r.x) : r.x.toFixed(1)}× usual`);
// What a row says in figures: its heat, its dollars, its mentions. The S&P 500 has no heat of its own and shows its week.
export const say = (k, r) => (k === 'hot' ? (r.spx ? pct(r.w, 1) : String(Math.round(r.heat))) : k === 'in' || k === 'out' ? cash(money(r)) : Math.round(r.n).toLocaleString('en-US'));
export const hue = (k, r) => (k === 'hot' ? (r.spx ? tone(r.w) : 'goldc') : k === 'in' || k === 'out' ? tone(money(r)) : '');
const two = (w, m) => [num(w) == null ? '' : `${pct(w, 1)} this week`, num(m) == null ? '' : `${pct(m, 1)} in a month`].filter(Boolean).join(', ');
export function sub(k, r) {
  const t = r.kind === 'themes' || r.spx ? '' : r.id;
  if (k === 'hot') return [t, r.spx ? 'this week' : two(r.w, r.m), r.new && !r.spx ? 'new on the list' : ''].filter(Boolean).join(', ');
  if (k === 'in' || k === 'out') return [r.spx ? 'its fund SPY' : t, num(r.chg) == null ? '' : `price ${pct(r.chg, 1)}`, num(r.share) == null ? '' : r.kind === 'etfs' ? `${pct(r.share, 1, false).replace('−', '')} of the fund` : ''].filter(Boolean).join(', ');
  return [t, times(r)].filter(Boolean).join(', ');
}
export function said(d, k, kind, span = 'w') {
  const m = d.mentions, f = d.flows;
  if (k === 'hot') return `Heat, 0 to 100: half the price’s six months, a third money coming in, the rest how much more it trades than usual. Closes of ${day(d.as_of)}.`;
  if (k === 'in' || k === 'out') return [kind === 'stocks' ? '' : `ETFs: shares created less shares redeemed in ${IN[span]} to ${day(f.as_of)}.`, kind === 'etfs' ? '' : `Stocks: an estimate from where each day closed in its range and how much traded, ${IN[span]} to ${day(f.stocks_as_of)}.`].filter(Boolean).join(' ');
  return `${kind === 'themes' ? 'Headlines that name it' : 'Headlines and Reddit'}, ${day(m.from)} to ${day(m.to)}${k === 'jump' ? ', far more than in a usual week' : ', beside a usual week'}.`;
}
// One theme, or one name people talk about: what the list knows of it.
export function one(d, r) {
  const q = (k, kind = r.kind) => list(d, kind, k).find((x) => x.id === r.id), h = q('hot') || {}, s = q('said') || q('jump') || {}, to = Date.parse(d.mentions.to + 'T12:00:00Z'), n = (s.wk || []).length;
  const fact = (a, v, t) => (v == null || v === '' || v === '–' ? null : [a, v, t || '']), rank = (v) => (num(v) == null ? null : `${Math.round(v)} of 100`);
  const stocks = r.kind === 'themes' ? [...list(d, 'stocks', 'hot').filter((x) => (x.themes || []).includes(r.id)), ...list(d, 'stocks', 'said')].filter((x, i, a) => x.heat != null && a.findIndex((y) => y.id === x.id) === i).slice(0, 8).map((x) => ({ id: x.id, name: x.name, v: num(x.w) })) : [];
  return { heat: num(h.heat), v: num(h.w ?? s.chg), fund: h.fund && /^[A-Z.]{1,6}$/.test(h.fund) ? h.fund : '', stocks, ex: (s.ex || []).filter((x) => /^https:\/\//.test(x.u || '')).slice(0, 8), weeks: (s.wk || []).map((v, i) => [new Date(to - (n - 1 - i) * 6048e5).toISOString().slice(0, 10), v]), n: num(s.n), usual: num(s.usual),
    facts: [fact('Month', num(h.m) == null ? null : pct(h.m, 1), tone(h.m)), fact('Year', num(h.y) == null ? null : pct(h.y, 1), tone(h.y)), fact('Money in or out this week', num(h.flow_w) == null ? null : cash(h.flow_w), tone(h.flow_w)), fact('Money in or out in a month', num(h.flow_m) == null ? null : cash(h.flow_m), tone(h.flow_m)), fact('Price strength', rank(h.momentum)), fact('Money coming in', rank(h.inflows)), fact('Trading above usual', rank(h.attention))].filter(Boolean) };
}
export const proof = (d) => { const t = d.test; return t && num(t.hot) != null && num(t.sp) != null ? `Hot is not a reason to buy: the 20 hottest stocks made ${(100 * t.hot).toFixed(1)}% a year since ${String(t.from).slice(0, 4)}, the S&P 500 ${(100 * t.sp).toFixed(1)}%.` : ''; };
