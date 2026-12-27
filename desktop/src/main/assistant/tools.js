'use strict';
// Which of JustHodl's tools a question is about. A plain word search (BM25) over what each tool says it does, with a list of words that
// mean the same in finance, and weights learned from his thumbs and from practice (memory.js).
const { READERS, words } = require('./facts');
const WEAK = new Set(words('last week next month year day time big high low good bad best way need see look')), LANDS = /\b(?:japan|china|germany|france|italy|spain|uk|britain|korea|taiwan|india|brazil|mexico|canada|australia|turkey|chile|poland|russia|indonesia|vietnam|hong kong|south africa|argentina|sweden|norway|switzerland|israel|egypt|nigeria|saudi|thailand|malaysia|philippines|singapore|netherlands|belgium|austria|greece|portugal|denmark|finland|ireland|peru|colombia)\b/i;
const SAME = ['fed federal reserve fomc powell', 'inflation cpi pce prices', 'job jobs employment payroll unemployment jobless labor', 'recession downturn contraction', 'crash crisis collapse meltdown', 'bitcoin btc crypto', 'ether eth ethereum crypto', 'oil crude wti brent energy', 'gold bullion metal', 'dollar dxy usd currency fx', 'bond treasury yield rate note', 'stock equity share', 'fund etf', 'buy accumulate long', 'sell distribute exit', 'liquidity money reserve', 'china chinese pboc', 'japan japanese yen boj', 'korea korean', 'europe euro ecb', 'spread credit junk', 'insider insiders executive director', 'dividend yield payout', 'housing home homes mortgage real estate', 'chip chips semiconductor semiconductors', 'ai artificial intelligence', 'leverage margin debt', 'option options gamma dealer vol', 'auction auctions bidding', 'short squeeze borrow', 'retail investor crowd reddit', 'senator congress politician', 'buyback buybacks repurchase', 'seasonality seasonal month', 'breadth participation advance decline', 'sector sectors rotation', 'shipping freight port', 'earnings eps revenue profit', 'tariff trade export import', 'cot futures positioning speculator', 'repo sofr funding plumbing', 'valuation cheap expensive pe', 'debt deficit fiscal'].map((l) => words(l));
class Tools {
  constructor(catalog, boost = () => 0) {
    this.boost = boost; this.L = [];
    for (const [k, R] of Object.entries(READERS)) this.L.push({ k, n: R.n, p: R.p, main: true, w: words(`${R.n} ${R.n} ${R.w} ${R.w}`) });
    const had = new Set(Object.keys(READERS));
    for (const t of (catalog && catalog.tools) || []) for (const k of t.k) { if (had.has(k)) continue; had.add(k); this.L.push({ k, n: t.n, p: t.p || '', main: false, w: words(`${t.n} ${t.n} ${k.replace(/^data\//, '').replace(/\.json$/, '').replace(/[-_/]/g, ' ')} ${t.w}`) }); }
    this.pages = ((catalog && catalog.pages) || []).map((p) => ({ ...p, w: words(`${p.n} ${p.p.replace(/[-/.]|html/g, ' ')}`) }));
    this.df = new Map(); for (const t of this.L) for (const w of new Set(t.w)) this.df.set(w, (this.df.get(w) || 0) + 1);
    this.avg = this.L.reduce((a, t) => a + t.w.length, 0) / Math.max(1, this.L.length);
  }
  widen(q) { const W = words(q), out = new Map(W.map((w) => [w, (WEAK.has(w) || (w === 'trade' && !/export|import|tariff|deficit|surplus|partner|balance/i.test(q))) && W.length > 1 ? .35 : 1])); for (const S of SAME) for (const w of W) if (S.includes(w)) for (const x of S) if (!out.has(x)) out.set(x, .35); return out; }
  // -> [{k, n, p, main, s}] best first
  find(q, n = 4) {
    const W = this.widen(q), N = this.L.length, out = [];
    const home = /\bmarkets?\b/i.test(q) && !/world|global|countr|abroad|emerging|developed|frontier|international/i.test(q) && !LANDS.test(q);   // "the market" is the American one
    for (const t of this.L) { let s = 0; for (const [w, g] of W) { const f = t.w.filter((x) => x === w).length; if (!f) continue; const idf = Math.log(1 + (N - this.df.get(w) + .5) / (this.df.get(w) + .5)); s += g * idf * f * 2.2 / (f + 1.2 * (.4 + .6 * t.w.length / this.avg)); } if (t.main) s *= 1.35; s += this.boost(t.k, [...W.keys()]) + (t.k === 'data/world-indices.json' && LANDS.test(q) ? 6 : 0); if (home && t.k === 'data/world-indices.json') s *= .3; if (/tool-verdict|jhsignal|registry|census|halflife/.test(t.k)) s *= .4;   // lists about the tools themselves, not about markets
      if (s > 0) out.push({ k: t.k, n: t.n, p: t.p, main: t.main, s }); }
    const keep = []; for (const t of out.sort((a, b) => b.s - a.s)) { const d = t.k.replace(/\.json$/, ''); if (!keep.some((x) => d.startsWith(x.k.replace(/\.json$/, '') + '/') || x.k.startsWith(d + '/'))) keep.push(t); if (keep.length >= n) break; } return keep;
  }
  page(q, n = 3) { const W = words(q); return this.pages.map((p) => ({ ...p, s: W.filter((w) => p.w.includes(w)).length / Math.sqrt(p.w.length || 1) })).filter((p) => p.s > .3).sort((a, b) => b.s - a.s).slice(0, n).map(({ n: t, p }) => ({ n: t, p })); }
}
module.exports = { Tools, SAME };
