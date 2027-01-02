// Symbols, prices and bars. Same sources as chart.html: the data proxy's quotes, bars and series.
import { useEffect, useState } from 'preact/hooks';
import alerts from 'desk/main/alerts';
import { proxy, proxyOrNull, docOrNull } from './net.js';
import { api } from './floor.js';
import { endOf } from './session.js';
import { mine, spelling } from './names.js';

export const SPX = '^GSPC';
export const NAMES = { '^GSPC': 'S&P 500', '^IXIC': 'Nasdaq Composite', '^NDX': 'Nasdaq 100', '^DJI': 'Dow Jones Industrial Average', '^RUT': 'Russell 2000', '^VIX': 'VIX volatility index', '^TNX': 'US 10-year yield', 'DX-Y.NYB': 'US dollar index', 'GC=F': 'Gold', 'SI=F': 'Silver', 'CL=F': 'Crude oil (WTI)', 'BZ=F': 'Brent oil', 'NG=F': 'Natural gas', 'HG=F': 'Copper', 'BTC-USD': 'Bitcoin', 'ETH-USD': 'Ether', 'EURUSD=X': 'Euro in dollars', SPY: 'S&P 500 fund (SPY)' };
const SHORT = { '^GSPC': 'S&P 500', '^IXIC': 'Nasdaq', '^NDX': 'Nasdaq 100', '^DJI': 'Dow', '^RUT': 'Russell 2000', '^VIX': 'VIX', '^TNX': 'US 10Y', 'DX-Y.NYB': 'Dollar', 'GC=F': 'Gold', 'SI=F': 'Silver', 'CL=F': 'Oil', 'BZ=F': 'Brent', 'NG=F': 'Nat gas', 'HG=F': 'Copper', 'BTC-USD': 'Bitcoin', 'ETH-USD': 'Ether' };
const learned = new Map();
export const learn = (s, name) => { if (s && name && !NAMES[s] && name !== mine(s)) learned.set(s, name); };
export const nameOf = (s) => mine(s) || NAMES[s] || learned.get(s) || '';
export const shortOf = (s) => SHORT[s] || (s.startsWith('feed:') ? nameOf(s) || s.slice(5).toUpperCase() : '') || (/^[a-z][\w-]*:/.test(s) ? s.slice(s.lastIndexOf('/') + 1 || s.indexOf(':') + 1) : s);

// One spelling per symbol, so a star or a drawing made on "SPX" is there on "^GSPC" too.
export function canon(raw) {
  const s = String(raw || '').trim();
  if (/^FRED:/.test(s)) return 'fred:' + s.slice(5);
  if (/^[a-z][a-z0-9-]*:/.test(s)) return s;                    // a series id keeps its letters as they are
  if (/^[A-Z]{2,3}1!$/.test(s)) return s.slice(0, -2) + '=F';      // the front contract, as Yahoo names it
  const src = alerts.priceSource(s);
  return src ? src.id : s.toUpperCase();
}
spelling(canon);
export function kindOf(sym) {
  if (/^[a-z][a-z0-9-]*:/.test(sym) || /^[A-Z_]+:/.test(sym)) return 'series';
  if (/-USD$/.test(sym)) return 'coin';
  if (/^\^/.test(sym) || sym === 'DX-Y.NYB') return 'index';
  if (/=F$/.test(sym)) return 'future';
  if (/=X$/.test(sym)) return 'fx';
  return 'stock';
}
// Indexes and metals have no hour-by-hour prices of their own here: the fund that follows them gives the shape inside the day,
// brought to the index's own close of each day.
const FOLLOWS = { '^GSPC': 'SPY', '^NDX': 'QQQ', '^IXIC': 'ONEQ', '^DJI': 'DIA', '^RUT': 'IWM', 'GC=F': 'GLD', 'SI=F': 'SLV', 'CL=F': 'USO' };
export const followOf = (sym) => FOLLOWS[sym] || '';
export const hasIntraday = (sym) => { const k = kindOf(sym); return k === 'stock' || k === 'coin' || !!FOLLOWS[sym]; };

const DAY = 86400;
const dayOf = (t, stock) => { let d = Math.floor(t / DAY) * DAY; if (stock) { const w = new Date(d * 1000).getUTCDay(); if (w === 6) d -= DAY; else if (w === 0) d -= 2 * DAY; } return d; };
const nyShift = (() => { const f = new Intl.DateTimeFormat('en-US', { timeZone: 'America/New_York', hourCycle: 'h23', year: 'numeric', month: 'numeric', day: 'numeric', hour: 'numeric', minute: 'numeric' }); const kept = new Map(); return (t) => { const k = Math.floor(t / 3600); if (!kept.has(k)) { const p = {}; for (const x of f.formatToParts(new Date(k * 3600000))) p[x.type] = +x.value; kept.set(k, Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute) / 1000 - k * 3600); } return t + kept.get(k); }; })();

export function toBars(docu, { daily = true, stock = false, raw = false } = {}) {
  const rows = Array.isArray(docu) ? docu : (docu && (docu.bars || docu.obs)) || [], out = new Map();
  for (const b of rows) {
    if (!b) continue;
    let t, o, h, l, c, v;
    if (Array.isArray(b)) { [t, c] = b; o = h = l = c; } else { t = b.time != null ? b.time : b.t != null ? b.t : b.date; o = b.open != null ? b.open : b.o; h = b.high != null ? b.high : b.h; l = b.low != null ? b.low : b.l; c = b.close != null ? b.close : b.c != null ? b.c : b.value; v = b.close != null || b.c != null ? (b.value != null ? b.value : b.volume != null ? b.volume : b.v) : null; }
    if (typeof t === 'string') t = Date.parse(t.length === 7 ? t + '-01T00:00:00Z' : t.length === 10 ? t + 'T00:00:00Z' : t) / 1000; else if (t > 1e11) t /= 1000;
    c = c == null || c === '' ? NaN : +c;
    if (!isFinite(t) || !isFinite(c) || (!Array.isArray(b) && c <= 0 && o != null)) continue;
    o = isFinite(+o) && o != null ? +o : c; h = isFinite(+h) && h != null ? Math.max(+h, o, c) : Math.max(o, c); l = isFinite(+l) && l != null && +l !== 0 ? Math.min(+l, o, c) : Math.min(o, c);
    const T = raw ? Math.floor(t) : daily ? dayOf(t, stock) : Math.floor(nyShift(t));
    out.set(T, { time: T, open: o, high: h, low: l, close: c, value: v == null || !isFinite(+v) ? null : +v });
  }
  return [...out.values()].sort((a, b) => a.time - b.time);
}
export function group(bars, by) {
  if (by === '1d') return bars;
  const out = [];
  let key = null, g = null;
  for (const b of bars) {
    const d = new Date(b.time * 1000);
    const k = by === '1M' ? d.getUTCFullYear() * 12 + d.getUTCMonth() : by === '1w' ? Math.floor((b.time / DAY - 4) / 7) : Math.floor(b.time / by) * by;
    if (k !== key) { g = { ...b }; if (typeof by === 'number') g.time = k; out.push(g); key = k; } else { g.high = Math.max(g.high, b.high); g.low = Math.min(g.low, b.low); g.close = b.close; g.value = g.value == null || b.value == null ? g.value : g.value + b.value; }
  }
  return out;
}

const enc = encodeURIComponent;
// The feed's own charts come from the feed, so a member needs nothing of the rest of the system.
const openData = new Map();
export function openChartData(sym) { const h = openData.get(sym); if (h && Date.now() - h.at < 3600000) return h.p; const p = api('chart', { id: sym }); openData.set(sym, { at: Date.now(), p }); p.catch(() => openData.delete(sym)); return p; }
export async function dailyBars(sym) {
  const kind = kindOf(sym);
  if (sym.startsWith('feed:')) { const d = await openChartData(sym); learn(sym, d.name); return toBars({ obs: d.obs }); }
  if (kind === 'series') {
    const d = await proxy(`series?id=${enc(sym)}`, { ttl: 900000, ms: 40000 });
    if (d && (d.name || d.title)) learn(sym, d.name || d.title);
    return toBars(d);
  }
  const stock = kind === 'stock';
  const main = toBars(await proxy(`yf-ohlc?symbol=${enc(sym)}&range=max`, { ttl: 300000, ms: 40000 }), { stock });
  // The banked history ends at the last close; the newest days come from the live side.
  const tail = stock ? await proxyOrNull(`ohlc?ticker=${enc(sym.replace('-', '.'))}&mult=1&span=day&tail=1`, { ttl: 60000 }) : await proxyOrNull(`yf-ohlc?symbol=${enc(sym)}&range=1mo&nowarehouse=1`, { ttl: 120000 });
  const t = toBars(tail, { stock }), last = main.length ? main[main.length - 1].time : 0;
  for (const b of t) if (b.time > last || (b.time === last && !stock)) { if (b.time === last) main.pop(); main.push(b); }
  return main;
}
const SPAN = { '5m': [5, 'minute', 7], '15m': [15, 'minute', 30], '1h': [1, 'hour', 120] };
const minutes = async (t, m, s, d) => toBars(await proxy(`ohlc?ticker=${enc(t.replace(/^([A-Z]+)-([A-Z])$/, '$1.$2'))}&mult=${m}&span=${s}&days=${d}`, { ttl: 60000, ms: 25000 }), { daily: false });
// Only the market's own hours: a thin trade before the open or after the close is not the day.
const OPEN = 570 * 60, LEN = { '5m': 300, '15m': 900, '1h': 3600 };
const regular = (b, len) => b.filter((x) => { const q = x.time % DAY; return q + len > OPEN && q < endOf(x.time - q); });
export async function insideDay(sym, m, s, d) {
  if (!FOLLOWS[sym]) return minutes(sym, m, s, d);
  const [b, own] = await Promise.all([minutes(FOLLOWS[sym], m, s, d), proxy(`yf-ohlc?symbol=${enc(sym)}&range=${d > 60 ? '1y' : d > 20 ? '3mo' : '1mo'}&nowarehouse=1`, { ttl: 60000 }).then((x) => toBars(x))]);
  const close = new Map(own.map((x) => [x.time, x.close])), last = new Map(), reg = regular(b, m * (s === 'hour' ? 3600 : 60));
  for (const x of reg) last.set(Math.floor(x.time / DAY) * DAY, x.close);
  let k = 0; const f = new Map(); for (const [t, c] of last) { if (close.has(t)) k = close.get(t) / c; if (k) f.set(t, k); }
  const first = [...f.values()][0]; if (!first) throw new Error('no scale');
  return reg.map((x) => { const q = f.get(Math.floor(x.time / DAY) * DAY) || first; return { time: x.time, open: x.open * q, high: x.high * q, low: x.low * q, close: x.close * q, value: null }; });
}
// Little lines on lists: a season of closes, never the whole history.
export async function season(sym) {
  const kind = kindOf(sym);
  if (kind === 'series' || sym.startsWith('feed:')) return (await dailyBars(sym)).slice(-60).map((b) => b.close);
  const b = toBars(await proxy(`yf-ohlc?symbol=${enc(sym)}&range=3mo&nowarehouse=1`, { ttl: 1800000 }), { stock: kind === 'stock' });
  return b.slice(-64).map((x) => x.close);
}
// The big line on Today: as much as the span needs and no more. [{ t, v }] and the close it is measured from.
export async function lineOf(sym, r) {
  const y = (range, interval = '1d') => proxy(`yf-ohlc?symbol=${enc(sym)}&range=${range}&interval=${interval}&nowarehouse=1`, { ttl: 300000 }).then((d) => toBars(d));
  if (r === '1D') { const [all, d] = await Promise.all([insideDay(sym, 5, 'minute', 6), y('1mo')]), own = kindOf(sym) === 'stock' ? regular(all, 300) : all, b = own.length ? own : all, day = Math.floor(b[b.length - 1].time / DAY) * DAY, l = b.filter((x) => x.time >= day), before = d.filter((x) => x.time < day).pop(); return { l: l.map((x) => ({ t: x.time, v: x.close })), base: before ? before.close : l[0].open, day, inside: true, whole: (endOf(day) / 60 - 570) / 5 }; }
  const b = r === 'All' ? await y('max', '1mo') : r === '5Y' ? await y('5y', '1wk') : await y('1y'), end = b[b.length - 1].time, n = { '1M': 31, '6M': 184 }[r], l = n ? b.filter((x) => x.time >= end - n * DAY) : b;
  return { l: l.map((x) => ({ t: x.time, v: x.close })), base: l[0].close };
}
// Hours on the chart are his own: Central time is an hour behind New York all year.
export async function barsFor(sym, iv) {
  if (SPAN[iv]) {
    const [m, s, d] = SPAN[iv];
    const his = (l) => l.map((x) => ({ ...x, time: x.time - 3600 }));
    if (FOLLOWS[sym]) return his(await insideDay(sym, m, s, d));
    const b = toBars(await proxy(`ohlc?ticker=${enc(sym.replace(/^([A-Z]+)-([A-Z])$/, '$1.$2'))}&mult=${m}&span=${s}&days=${d}`, { ttl: 60000, ms: 40000 }), { daily: false });
    return his(kindOf(sym) === 'stock' ? regular(b, LEN[iv]) : b);
  }
  if (iv === '4h') return group(await barsFor(sym, '1h'), 4 * 3600);
  const all = await dailyBars(sym);
  return group(all, iv);
}

/* ---------- live prices: one shared reader for every row on screen ---------- */
const live = new Map();       // sym -> { px, chg, pct, at }
const want = new Map();       // sym -> count
const ears = new Set();
let timer = 0, busy = false, soon = 0, missed = 0;
export const liveOf = (s) => live.get(s) || null;
let tell = 0;
// A row is drawn again only when a price really moved, and rows that moved together are drawn once.
export function put(sym, q) { const o = live.get(sym); live.set(sym, q); if (!o || o.px !== q.px || o.pct !== q.pct) { clearTimeout(tell); tell = setTimeout(() => { for (const f of ears) f(); }, 90); } }
async function round() {
  if (busy || document.hidden || !want.size) return;
  busy = true;
  try {
    const all = [...want.keys()], st = all.filter((s) => kindOf(s) === 'stock').slice(0, 120), rest = all.filter((s) => !['stock', 'series'].includes(kindOf(s))).slice(0, 18);
    const jobs = [];
    for (let i = 0; i < st.length; i += 60) {
      const part = st.slice(i, i + 60);
      jobs.push(proxyOrNull(`quotes?tickers=${enc(part.map((s) => s.replace('-', '.')).sort().join(','))}`, { ttl: 20000 }).then((d) => { const t = (d && d.tickers) || {}; for (const s of part) { const q = t[s.replace('-', '.')]; if (q && q.price > 0) put(s, { px: q.price, chg: q.change, pct: q.changePct, prev: q.prevClose, hi: q.high, lo: q.low, vol: q.volume, at: q.lastTradeTs || q.updatedTs || 0 }); } }));
    }
    // A month, not five days: over five days the source answers with nothing for gold, oil and every other future (Dec 31 2026).
    for (const s of rest) jobs.push(proxyOrNull(`yf-ohlc?symbol=${enc(s)}&range=1mo&nowarehouse=1`, { ttl: 60000 }).then((d) => { const b = toBars(d); if (b.length > 1) { const a = b[b.length - 1], p = b[b.length - 2].close; put(s, { px: a.close, chg: a.close - p, pct: (a.close / p - 1) * 100, prev: p, hi: a.high, lo: a.low, at: a.time * 1000 }); } }));
    await Promise.all(jobs);
    // A price that did not come is asked for again within seconds, three times at most, not at the next half minute.
    if (missed < 3 && [...st, ...rest].some((x) => !live.has(x))) { missed++; clearTimeout(soon); soon = setTimeout(round, 2500 * missed); }
  } finally { busy = false; }
}
export function useLive(list) {
  const key = (Array.isArray(list) ? list : [list]).filter(Boolean).join(',');
  const [, tick] = useState(0);
  useEffect(() => {
    const syms = key ? key.split(',') : [];
    for (const s of syms) want.set(s, (want.get(s) || 0) + 1);
    const f = () => tick((n) => n + 1);
    ears.add(f);
    if (syms.some((s) => !live.has(s))) { missed = 0; clearTimeout(soon); soon = setTimeout(round, 30); }
    if (!timer) timer = setInterval(round, 30000);
    return () => { ears.delete(f); for (const s of syms) { const n = want.get(s) - 1; n > 0 ? want.set(s, n) : want.delete(s); } };
  }, [key]);
  return live;
}
document.addEventListener('visibilitychange', () => { if (!document.hidden) round(); });

// The S&P 500 map every five minutes: every member's move, sector and size.
export const MAP = 'data/market-map.json';
export async function closeName(sym) { if (nameOf(sym)) return nameOf(sym); const d = await docOrNull(`data/smart-money-footprints/t/${sym}.json`, { ttl: 3600000 }); if (d && (d.n || d.name)) learn(sym, d.n || d.name); return nameOf(sym); }

// Two years at once, while the whole history is still on its way (a chart on a weak signal).
export const quickBars = async (sym) => { const k = kindOf(sym); if (k === 'series' || sym.startsWith('feed:')) return []; return toBars(await proxy(`yf-ohlc?symbol=${enc(sym)}&range=2y&nowarehouse=1`, { ttl: 300000, ms: 12000 }), { stock: k === 'stock' }); };
