// His watchlists as the system reads them every morning (data/watch-barometers.json and l/<id>.json, from scripts/watch_barometers):
// the question each list asks, its answer today, where its gauge stands in its own past, and every ticker in it. Pure, tested in test/lists.test.mjs.
export const INDEX = 'data/watch-barometers.json', MARKET = 'data/watch-barometers/market.json';
export const one = (id) => `data/watch-barometers/l/${encodeURIComponent(id)}.json`;
const num = (v) => typeof v === 'number' && isFinite(v);
// Red first, then his other colors as he keeps them.
export const COLORS = [['20077791', 'red', '242,54,69'], ['91314743', 'blue', '71,122,255'], ['82604570', 'green', '24,176,148'], ['71699273', 'orange', '255,152,0'], ['87717856', 'purple', '186,85,211'], ['68114374', 'cyan', '0,188,212'], ['82577015', 'pink', '255,92,150']];
export const colorOf = (id) => COLORS.find((c) => c[0] === String(id)) || null;
// A name he wrote as "Title: what it is for" or "Title - WHAT IT IS FOR": the title, then the words.
export function split(n) { const s = String(n || '').trim(), m = /^(.{2,70}?)\s*(?::\s+|\s[-–]\s)(.+)$/.exec(s), c = (x) => x.charAt(0).toUpperCase() + x.slice(1); return m ? [c(m[1]), /[a-z]/.test(m[2]) ? c(m[2]) : c(m[2].toLowerCase())] : [c(s), '']; }
// The index as rows: { id, n, title, words, ask, ans, v, month, year, sp, g, live, of }.
export function rows(d) {
  return ((d && d.lists) || []).map((x) => { const [title, words] = split(x.n); return { id: x.id, n: x.n, title, words, ask: x.ask || '', ans: (x.ans && x.ans[2]) || '', v: num(x.v) ? x.v : null, month: num(x.v) && num(x.a) ? x.v - x.a : null, year: num(x.v) && num(x.b) ? x.v - x.b : null, sp: (x.sp || []).filter(num), g: x.g, live: x.r || 0, of: x.m || 0, color: colorOf(x.id) }; });
}
export const groups = (d, l) => ((d && d.groups) || []).filter(([g]) => g !== 'CO' && l.some((x) => x.g === g));
const words = (q) => String(q || '').toLowerCase().split(/\s+/).filter(Boolean);
export const SORTS = [['move', 'Moved most'], ['high', 'Highest'], ['low', 'Lowest'], ['name', 'By name']];
export function pick(l, { g = '', q = '', by = 'move' } = {}) {
  const w = words(q), out = l.filter((x) => !x.color && (!g || x.g === g) && w.every((y) => (x.n + ' ' + x.ans).toLowerCase().includes(y))), big = (v) => (v == null ? -1 : v);
  return out.sort(by === 'name' ? (a, b) => a.title.localeCompare(b.title) : by === 'high' ? (a, b) => big(b.v) - big(a.v) : by === 'low' ? (a, b) => (a.v == null) - (b.v == null) || a.v - b.v : (a, b) => big(b.month == null ? null : Math.abs(b.month)) - big(a.month == null ? null : Math.abs(a.month)));
}
// One list. Its gauge is one figure a week from day d0.
export const line = (d) => { const h = d && d.hist; if (!h || !h.g) return []; const step = 7; return h.g.map((v, i) => [new Date((h.d0 + i * step) * 864e5).toISOString().slice(0, 10), v]).filter((p) => num(p[1]) && (p[0] >= '1996' || h.g.length < 200)); };
// A change as it is read: a rate in points, a price in per cent.
export const change = (r, k) => { const v = r[k]; if (!num(v)) return ''; const a = Math.abs(v), t = r.u ? (a >= 10 ? a.toFixed(1) : a.toFixed(2)) : a >= 1000 ? Math.round(a).toLocaleString('en-US') : a >= 100 ? a.toFixed(0) : a.toFixed(1); return (Number(t.replace(/,/g, '')) === 0 ? '' : v < 0 ? '−' : '+') + t + (r.u ? '' : '%'); };
export const side = (r, k) => { const t = change(r, k); return t[0] === '+' ? 'up' : t[0] === '−' ? 'dn' : ''; };
export const TSORT = [['own', 'As you made it'], ['up', 'Up most'], ['down', 'Down most']];
// On a year, in per cent or points: two scales that only compare after each is set against its own usual change (z or m).
export function tickers(d, by = 'own', q = '') {
  const w = words(q), l = ((d && d.rows) || []).filter((r) => w.every((y) => (r.s + ' ' + r.n).toLowerCase().includes(y))), z = (r) => (num(r.m) ? r.m : num(r.z) ? r.z : null);
  return by === 'own' ? l : l.filter((r) => z(r) != null && (by === 'up' ? z(r) > 0 : z(r) < 0)).sort((a, b) => (by === 'up' ? z(b) - z(a) : z(a) - z(b)));
}
// The S&P 500's own changes, to stand on top of every list. Weekly closes, newest last.
export const spx = (m) => { const s = m && m.s && m.s.spx; if (!Array.isArray(s) || s.length < 54) return null; const e = s[s.length - 1], ch = (h) => { const o = s[s.length - 1 - h]; return o ? (e / o - 1) * 100 : null; }; return { s: 'SPX', n: 'S&P 500', u: 0, q: ch(13), y: ch(52), spx: 1 }; };
// "ssssttt": each week's place against the ticker's usual three-month change, half a usual move to a letter, g = none.
export const beats = (h, n = 104) => [...String(h || '')].slice(-n).map((c) => (c === '.' ? null : (c.charCodeAt(0) - 103) / 2));
export const code = (s) => { const t = String(s || ''); return /[+*/()]|:.*:/.test(t) ? 'Your formula' : t.split(':').pop(); };
export const plainName = (r) => (r.n && r.n !== r.s ? r.n : code(r.s));
// A single ticker or FRED series has a chart of its own here; a formula or a code only TradingView knows has not.
export const single = (s) => !/[+*/()]/.test(s) && (String(s).match(/:/g) || []).length <= 1;
// Every live ticker's own line, one figure a week, in 256 files; counted as scripts/watch_barometers/shards.py counts.
export function shard(s) { let h = 0; for (let i = 0; i < s.length; i++) h = (Math.imul(h, 31) + s.charCodeAt(i)) >>> 0; return `data/watch-barometers/s/${(h % 256).toString(16).padStart(2, '0')}.json`; }
export function own(d, s, year) {
  const o = d && Object.prototype.hasOwnProperty.call(d, s) ? d[s] : null; if (!o || !o.v) return null; let t = 0; const u = o.u || '', times = /\b(million|mil\.)/i.test(u) ? 1e6 : /\b(billion|bil\.)/i.test(u) ? 1e9 : /\bthousand/i.test(u) ? 1e3 : 1, iso = (k) => new Date(k * 864e5).toISOString().slice(0, 10), a = o.v.map((v, i) => { t = i ? t + o.d[i] : o.d[0]; return [t, v * times]; });
  const rate = /%|percent|rate|bp|point/i.test(o.u || ''), from = Date.UTC(1996, 0, 1) / 864e5; let p = a;
  if (year) { let j = 0; p = []; for (const x of a) { while (j + 1 < a.length && a[j + 1][0] <= x[0] - 363) j++; const b = a[j]; if (b[0] <= x[0] - 363 && x[0] - b[0] < 430 && (rate || b[1] > 0)) p.push([x[0], rate ? x[1] - b[1] : (x[1] / b[1] - 1) * 100]); } }
  const late = p.filter((x) => x[0] >= from); return { name: o.n, unit: o.u, how: o.h, rate, v: (late.length > 20 ? late : p).map((x) => [iso(x[0]), x[1]]) };
}
export const level = (v) => { const a = Math.abs(v), big = [[1e12, 'T'], [1e9, 'B'], [1e6, 'M']].find((x) => a >= x[0]); return `${v < 0 ? '−' : ''}${big ? (a / big[0]).toFixed(2) + ' ' + big[1] : a.toLocaleString('en-US', { maximumFractionDigits: a >= 1000 ? 0 : a >= 1 ? 2 : 4 })}`; };
