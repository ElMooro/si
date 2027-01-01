// His trading journal on the phone (trade-journal.html is the whole of it): the same trades in the same private store, read and saved
// through the site's door with his own sign-in, and the same arithmetic (jh-trade-core.js). Pure; tested in test/journal.test.mjs. The arithmetic is handed in.
export const API = 'https://justhodl.ai/_door/p/owner-api/trades';
export function kit(C) {
  const num = (v) => typeof v === 'number' && isFinite(v);
  const keyOf = (t) => (t.kind === 'coin' ? t.ticker + '-USD' : t.ticker.replace(/\./g, '-'));
  const usd = (v, sign) => { if (!num(v)) return '–'; const a = Math.abs(v); return `${v < 0 && a >= 0.005 ? '−' : sign && v > 0 ? '+' : ''}$${a.toLocaleString('en-US', { minimumFractionDigits: a < 1000 && a % 1 ? 2 : 0, maximumFractionDigits: a < 1000 ? 2 : 0 })}`; };
  // Every trade with its result: closed ones from what he was paid, open ones at the price of now; beside each the same dollars in the S&P 500.
  function read(doc, px = {}, spy = null) {
    return ((doc && doc.trades) || []).map((t) => {
      const x = C.derive(t), b = C.beside(t, x, null, spy), p = px[keyOf(t)], live = !x.closed && num(p) && x.held > 0 ? (x.long ? 1 : -1) * (x.held * p - x.basis) - x.feesLeft : null;
      const all = x.closed ? x.net : live == null ? null : x.net + live;
      return { t, x, key: keyOf(t), price: num(p) ? p : null, all, pct: x.closed ? x.pct : all == null || !x.bought ? null : (100 * all) / x.bought, spx: b.spx, spxPct: b.spxPct };
    }).sort((a, b) => a.x.closed - b.x.closed || ((b.x.to || b.x.from) < (a.x.to || a.x.from) ? -1 : 1));
  }
  function total(l) { const a = l.filter((z) => z.all != null), c = l.filter((z) => z.x.closed), s = a.filter((z) => z.spx != null); return { n: l.length, open: l.length - c.length, won: c.filter((z) => z.all > 0).length, closed: c.length, all: a.length ? a.reduce((x, z) => x + z.all, 0) : null, spx: s.length && s.length === a.length ? s.reduce((x, z) => x + z.spx, 0) : null }; }
  const DAY = /^\d{4}-\d\d-\d\d$/;
  // The form -> a trade as the store takes it, or the words that say what is missing.
  function make(f, today, stamp) {
    const coin = f.kind === 'coin', s = coin ? C.coinOf(String(f.sym || '').trim().toUpperCase()).sym : String(f.sym || '').trim().toUpperCase(), p = C.num(f.p), raw = String(f.q || '').trim(); let q = C.num(raw);
    if (!/^[A-Z0-9][A-Z0-9.\-]{0,19}$/.test(s || '')) return { bad: 'Type the symbol, like NVDA.' };
    if (!DAY.test(f.d || '') || f.d > today) return { bad: 'Pick the day you bought. It can’t be in the future.' };
    if (!(p > 0)) return { bad: 'Type the price you paid for one.' };
    if (!(q > 0)) return { bad: 'Type how many, or the amount with a $ in front.' };
    if (/^\$/.test(raw)) q = +(q / p).toPrecision(12);
    const long = f.dir !== 'SHORT', o = { source: 'typed', kind: coin ? 'coin' : 'stock', direction: long ? 'LONG' : 'SHORT', ticker: s, fills: [{ i: 'h' + C.hash(s + f.d + p + q + stamp), d: f.d, s: long ? 'B' : 'S', q, p, f: 0 }] };
    for (const [k, w] of [['stop', 'The stop is a price.'], ['target', 'The target is a price.']]) { const v = C.num(f[k]); if (String(f[k] || '').trim() && !(v > 0)) return { bad: w }; o[k] = v > 0 ? v : null; }
    o.thesis = String(f.why || '').trim().slice(0, 4000); return { trade: o };
  }
  // He sold (or bought back) some or all of an open one.
  function sell(z, f, today, stamp) {
    const p = C.num(f.p), q = String(f.q || '').trim() ? C.num(f.q) : z.x.held, last = C.legs(z.t).slice(-1)[0];
    if (!DAY.test(f.d || '') || f.d > today || f.d < last.d) return { bad: 'Pick the day: on or after the last buy, and not in the future.' };
    if (!(p > 0)) return { bad: 'Type the price.' };
    if (!(q > 0) || q > z.x.held * (1 + 1e-9)) return { bad: `You hold ${+z.x.held.toPrecision(8)} of it.` };
    return { trade: { ...fresh(z.t), fills: [...C.legs(z.t), { i: 'h' + C.hash(z.t.ticker + f.d + p + q + stamp + 's'), d: f.d, s: z.x.long ? 'S' : 'B', q, p, f: 0 }] } };
  }
  const KEEP = ['id', 'ticker', 'kind', 'direction', 'source', 'account', 'stop', 'target', 'thesis', 'lesson', 'setup', 'tags', 'mistakes', 'signals_used', 'rating', 'exit_reason', 'said'];
  function fresh(t) { const o = {}; for (const k of KEEP) if (t[k] != null) o[k] = t[k]; o.fills = C.legs(t); return o; }
  const bars = (d) => C.bars(d);
  const shares = (v) => (+v.toPrecision(8)).toLocaleString('en-US', { maximumFractionDigits: 8 });
  return { keyOf, usd, read, total, make, sell, fresh, bars, shares };
}
