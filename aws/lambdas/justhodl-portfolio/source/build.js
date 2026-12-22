'use strict';
/* Turns prices, filings and today's readings into the published documents. Pure: no network, no clock (times are passed in). */
const M = require('./model.js'), co = require('./company.js'), C = M.C;
const { K, FACTORS } = C, W = 52;
const r4 = (x) => (x == null || !Number.isFinite(x) ? null : +x.toFixed(4)), r3 = (x) => (x == null || !Number.isFinite(x) ? null : +x.toFixed(3));
const small = { b: [1, 0.5, 0, 0, 0, 0, 0, 0, 0.2], own: 0.6 };              // private and small-cap stakes held by a treasury company: a volatile small stock
const PREM = { hm: 6, perm: 0.25, own: 0.42 };                                // premium swings: fade by half in about 6 months, a quarter of each never fades, 42% a year

/* his seven, S&P 500 first */
const SEVEN = [
  { s: 'SPY', n: 'S&P 500', short: 'S&P 500', kind: 'factor', i: 0, cls: 'Stocks', fee: 0.0009 },
  { s: 'BILL', n: 'Short-term Treasuries', short: 'T-bills', kind: 'cash', cls: 'Cash', etf: 'SGOV or BIL', fee: 0.0009 },
  { s: 'BTC', n: 'Bitcoin', short: 'Bitcoin', kind: 'factor', i: 7, cls: 'Coins', fee: 0.0025 },
  { s: 'ETH', n: 'Ether', short: 'Ether', kind: 'factor', i: 8, cls: 'Coins', fee: 0.0025 },
  { s: 'MSTR', n: 'Strategy (MicroStrategy)', short: 'MSTR', kind: 'treasury', cls: 'Coin companies' },
  { s: 'BMNR', n: 'Bitmine Immersion', short: 'BMNR', kind: 'treasury', cls: 'Coin companies' },
  { s: 'BTBT', n: 'Bit Digital', short: 'BTBT', kind: 'treasury', cls: 'Coin companies' },
];
/* what can be added with one press; role: hedge = held for bad times, more = another source of return */
const EXTRAS = [
  { s: 'SHY', n: '1 to 3 year Treasuries', role: 'hedge', cls: 'Bonds' }, { s: 'IEF', n: '7 to 10 year Treasuries', role: 'hedge', i: 2, cls: 'Bonds' }, { s: 'TLT', n: '20+ year Treasuries', role: 'hedge', cls: 'Bonds' }, { s: 'TIP', n: 'Inflation-protected Treasuries', role: 'hedge', cls: 'Bonds' },
  { s: 'GLD', n: 'Gold', role: 'hedge', i: 3, cls: 'Metals' }, { s: 'SLV', n: 'Silver', role: 'more', cls: 'Metals' }, { s: 'UUP', n: 'US dollar', role: 'hedge', cls: 'Dollar' },
  { s: 'DBMF', n: 'Managed futures (DBMF)', role: 'hedge', cls: 'Trend funds' }, { s: 'KMLM', n: 'Managed futures (KMLM)', role: 'hedge', cls: 'Trend funds' }, { s: 'CTA', n: 'Managed futures (CTA)', role: 'hedge', cls: 'Trend funds' },
  { s: 'BTAL', n: 'Calm stocks against wild ones', role: 'hedge', cls: 'Crash funds', cover: true }, { s: 'TAIL', n: 'Crash insurance (TAIL)', role: 'hedge', cls: 'Crash funds', cover: true }, { s: 'CAOS', n: 'Crash insurance (CAOS)', role: 'hedge', cls: 'Crash funds', cover: true },
  { s: 'QQQ', n: 'Nasdaq 100', role: 'more', i: 1, cls: 'Stocks' }, { s: 'USMV', n: 'Calmer US stocks', role: 'more', cls: 'Stocks' }, { s: 'SCHD', n: 'US dividend payers', role: 'more', cls: 'Stocks' }, { s: 'XLP', n: 'Consumer staples', role: 'more', cls: 'Stocks' }, { s: 'XLU', n: 'Utilities', role: 'more', cls: 'Stocks' }, { s: 'XLV', n: 'Health care', role: 'more', cls: 'Stocks' },
  { s: 'SMH', n: 'Chip makers', role: 'more', cls: 'Stocks' }, { s: 'IWM', n: 'Small US companies', role: 'more', cls: 'Stocks' }, { s: 'EFA', n: 'Developed markets abroad', role: 'more', cls: 'Stocks' }, { s: 'EEM', n: 'Emerging markets', role: 'more', cls: 'Stocks' }, { s: 'VNQ', n: 'Real estate', role: 'more', cls: 'Stocks' },
  { s: 'HYG', n: 'Junk bonds', role: 'more', i: 6, cls: 'Bonds' }, { s: 'LQD', n: 'Company bonds', role: 'more', cls: 'Bonds' }, { s: 'DBC', n: 'Commodities', role: 'more', cls: 'Commodities' }, { s: 'COIN', n: 'Coinbase', role: 'more', cls: 'Coin companies', one: true }, { s: 'NVDA', n: 'Nvidia', role: 'more', cls: 'Stocks', one: true },
];
const GOALS = [{ id: 'cautious', n: 'Cautious', limit: 0.10 }, { id: 'balanced', n: 'Balanced', limit: 0.20 }, { id: 'aggressive', n: 'Aggressive', limit: 0.35 }];
const METHODS = [
  { id: 'steady', n: 'Suggested mix', why: 'Half resampled, half equal risk by family, held to the loss limit. It leans on return guesses only half way, so it moves least when a guess is wrong.' },
  { id: 'resampled', n: 'Resampled', why: 'Finds the best mix on 24 different versions of the future, each with its own return guesses, and averages them.' },
  { id: 'riskparity', n: 'Equal risk by family', why: 'Holdings that move together count as one family. Every family brings the same risk. Uses no return guess at all.' },
  { id: 'hrp', n: 'Risk by family', why: 'Groups holdings that move together, then splits risk between the groups (hierarchical risk parity).' },
  { id: 'bl', n: 'Black-Litterman', why: 'Starts from what the market implies, adds today’s tested readings, then weighs return against ups and downs.' },
  { id: 'limited', n: 'Loss-limited best case', why: 'The highest growth with the average bad year inside your limit. Sharpest on paper and the most sensitive to a wrong guess.' },
  { id: 'drawdown', n: 'Fall-limited', why: 'Same, but the limit is on the deepest fall along the way instead of the year-end loss.' },
  { id: 'equal', n: 'Equal weights', why: 'The same money in each one, single companies capped at 10%.' },
];

/* scenarios: each is the middle of what the factors really did in the listed stretches */
const SCEN = [
  { id: 'recession', n: 'Recession', months: 9, text: 'Profits and jobs shrink, stocks fall in steps and the Fed cuts.', win: [['2001-02-02', '2001-09-21', 'Dot-com recession'], ['2007-12-28', '2008-09-12', 'First leg of 2008'], ['2020-02-14', '2020-03-20', 'Covid shutdown']] },
  { id: 'swan', n: 'Black swan', months: 1.5, text: 'A sudden shock nobody saw coming. Everything risky is sold at once within weeks.', win: [['2008-09-19', '2008-10-24', 'Weeks after Lehman'], ['2020-02-14', '2020-03-20', 'Covid shutdown'], ['2001-08-31', '2001-09-21', 'September 11']] },
  { id: 'crisis', n: 'Financial crisis', months: 17, text: 'Banks fail, lending stops and stocks lose about half over a year and a half.', win: [['2007-10-12', '2009-03-06', 'Global financial crisis']] },
  { id: 'boom', n: 'Boom', months: 12, text: 'Profits rise, credit is easy and buyers chase.', win: [['1998-10-09', '1999-10-08', 'Dot-com boom'], ['2009-03-06', '2010-03-05', 'Rebound of 2009'], ['2020-03-20', '2021-03-19', 'Rebound of 2020'], ['2023-01-06', '2024-01-05', 'AI rally']] },
  { id: 'liquidity', n: 'Large Fed liquidity injection', months: 6, text: 'The Fed buys bonds and floods banks with cash.', win: [['2009-03-13', '2009-09-11', 'First round of bond buying'], ['2010-11-05', '2011-05-06', 'Second round'], ['2012-09-14', '2013-03-15', 'Third round'], ['2020-03-27', '2020-09-25', 'Covid bond buying']] },
  { id: 'tightening', n: 'Fed tightening', months: 10, text: 'The Fed lifts rates and shrinks its holdings, cash gets scarce.', win: [['1994-02-04', '1994-12-09', '1994 rate rises'], ['2018-01-26', '2018-12-21', '2018 rate rises'], ['2022-01-07', '2022-10-14', '2022 rate rises']] },
  { id: 'winter', n: 'Coin winter', months: 12, text: 'Coins fall for a year while stocks hold up better.', win: [['2017-12-15', '2018-12-14', '2018 coin winter'], ['2021-11-12', '2022-11-18', '2022 coin winter']] },
];
const REPLAYS = [
  { id: 'dotcom', n: 'Dot-com bust', a: '2000-03-24', b: '2002-10-04' }, { id: 'gfc', n: 'Financial crisis', a: '2007-10-12', b: '2009-03-06' }, { id: 'euro', n: 'Euro debt scare', a: '2011-04-29', b: '2011-09-30' }, { id: 'winter18', n: '2018 coin winter', a: '2017-12-15', b: '2018-12-21' },
  { id: 'covid', n: 'Covid shutdown', a: '2020-02-14', b: '2020-03-20' }, { id: 'cash20', n: 'Fed cash flood', a: '2020-03-20', b: '2021-03-19' }, { id: 'y2022', n: '2022 rate rises', a: '2022-01-07', b: '2022-10-14' }, { id: 'ai', n: 'AI rally', a: '2023-01-06', b: '2024-01-05' }, { id: 'now', n: 'This fall in coins', a: null, b: null },
];

function windowMoves(d, a, b) { let i = d.weeks.findIndex((x) => x > a), j = -1; for (let t = 0; t < d.weeks.length; t++) if (d.weeks[t] <= b) j = t; if (i < 0 || j < i) return null; const o = d.fw.map((f) => { let s = 0; for (let t = i; t <= j; t++) { if (f[t] == null) return null; s += f[t]; } return s; }); return { from: i, to: j, m: o, weeks: j - i + 1 }; }
const median = (x) => C.q(C.sorted(x), 0.5);
/* how far coins fell for every 1% (in logs) the S&P 500 fell, middle of the slumps of 8% or more since 2014 */
function slumpBeta(d) {
  const f = d.fw[0], out = { list: [] }; let pk = 0, at = 0, lv = 0, lo = 0, la = 0; const L = f.map((x) => (lv += x || 0)), from = d.weeks.findIndex((x) => x >= '2014-01-01');
  const add = () => { if (lo - pk < -0.08 && la > at) { const w = windowMoves(d, d.weeks[at], d.weeks[la]); if (w) out.list.push({ a: d.weeks[at], b: d.weeks[la], m: w.m.map(r4) }); } };
  pk = lo = L[from]; at = la = from; for (let t = from + 1; t < L.length; t++) { if (L[t] >= pk) { add(); pk = lo = L[t]; at = la = t; } else if (L[t] < lo) { lo = L[t]; la = t; } } add();
  for (const i of [7, 8]) { const x = out.list.filter((w) => w.m[i] != null).map((w) => w.m[i] / w.m[0]); out[i] = x.length ? C.clamp(median(x), 1, 3) : 1.5; } return out;
}
function calmer(d, i, w) { if (w.from == null) return 1; const f = d.fw[i], a = f.slice(Math.max(0, w.from - 26), w.from + 52).filter((x) => x != null), b = f.slice(-104); return C.clamp(C.sd(b) / C.sd(a), 0.4, 1); }
function scenarios(d) {
  const tb = slumpBeta(d);
  return SCEN.map((s) => {
    const ws = s.win.map((w) => Object.assign({ n: w[2], a: w[0], b: w[1] }, windowMoves(d, w[0], w[1]) || { m: d.fw.map(() => null) }));
    // a coin move from when coins swung more is scaled down to how much they swing now
    const sh = FACTORS.map((_, i) => { const x = ws.map((w) => (w.m[i] == null ? null : i >= 7 ? w.m[i] * calmer(d, i, w) : w.m[i])).filter((v) => v != null); return x.length >= Math.min(2, s.win.length) || (i < 7 && x.length) ? median(x) : null; });
    // coins never lived through most of these: where stocks fall, they are given their usual fall against stocks in stock slumps since 2014
    const lean = sh.map((v, i) => (v == null && i >= 7 && sh[0] < 0 ? r4(tb[i] * sh[0]) : null));
    return { id: s.id, lean, n: s.n, months: s.months, text: s.text, shock: sh.map(r4), seen: ws.map((w) => ({ n: w.n, a: w.a, b: w.b, m: w.m.map(r4) })), state: s.id === 'boom' || s.id === 'liquidity' ? 1 : 2 };
  });
}

/* every asset the page can price: his seven, then the extras */
function assets(d, cal, pm, sheets, coin) {
  const list = [], info = {};
  const wy = d.wk.WYFI ? C.describe('WYFI', d.wk.WYFI, d.fw, cal, { cls: 'stock', cashW: d.cashW }) : null; if (wy) wy.px = d.px.WYFI;
  for (const a of SEVEN) {
    let p = null;
    if (a.kind === 'cash') p = { s: a.s, kind: 'cash', fee: a.fee }; else if (a.kind === 'factor') p = M.fac(a.s, a.i, a.fee);
    else { p = sheets[a.s] && d.px[a.s] ? co.perShare(sheets[a.s], d.px[a.s], coin, wy, small, PREM) : null; if (!p) { p = C.describe(a.s, d.wk[a.s], d.fw, cal, { cls: 'coin', cashW: d.cashW, min: 26 }); if (p) p.plain = true; } }
    if (!p) continue; list.push(p); info[a.s] = Object.assign({ mine: true }, a);
  }
  for (const a of EXTRAS) {
    if (!d.wk[a.s]) continue; const p = a.i != null ? M.fac(a.s, a.i) : C.describe(a.s, d.wk[a.s], d.fw, cal, { cls: a.one ? 'stock' : 'fund', cashW: d.cashW, srSd: a.cover ? 0.3 : 0.15, min: 78 }); if (!p) continue; if (a.cover && p.a > 0) p.a = 0;      // insurance is never assumed to pay for itself
     list.push(p); info[a.s] = Object.assign({}, a);
  }
  return { list, info, wyfi: wy };
}
const slim = (p) => { const o = {}; for (const k in p) { const v = p[k]; o[k] = typeof v === 'number' ? +v.toPrecision(6) : Array.isArray(v) ? v.map((x) => (typeof x === 'number' ? +x.toPrecision(5) : x && typeof x === 'object' ? slim(x) : x)) : v && typeof v === 'object' && !Array.isArray(v) ? slim(v) : v; } return o; };
const rd = (o) => { const r = {}; for (const k in o) r[k] = r4(o[k]); return r; };

/* today: weights for every goal and method, then the long run on fresh paths */
function today(d, ctx, opts) {
  const { cal, list, info } = ctx, seed = opts.seed, tick = opts.clock || (() => 0), t0 = tick(), cash = cal.cash, meta = list.map((p) => ({ s: p.s, cash: p.kind === 'cash', one: p.kind === 'treasury' || info[p.s].one }));
  const mine = list.map((_, i) => i).filter((i) => info[list[i].s].mine), n7 = mine.length;
  const sim = C.simulate(cal, opts.pilot || 20000, seed), A = list.map((p) => C.asset(cal, sim, p, seed)), A7 = mine.map((i) => A[i]), L7 = mine.map((i) => list[i]), m7 = mine.map((i) => meta[i]);
  const mixes = [], goals = {}, mo = { take: opts.take || 4000 }, T_one = (i) => meta[i].one;
  for (const g of GOALS) {
    const R = C.methods(A7, m7, g.limit, Object.assign({}, mo, { hi: m7.map((m) => (m.one ? 0.1 : 1)), shift: C.shifter(cal, L7) }));
    goals[g.id] = { limit: g.limit, w: {} };
    for (const k in R.w) { const w = new Float64Array(list.length); mine.forEach((i, j) => { w[i] = R.w[k][j]; }); goals[g.id].w[k] = w; mixes.push({ id: g.id + ':' + k, w }); }
    // the same goal when gold, bonds, trend funds and the rest may be used too: up to four additions, picked one at a time by how much they add
    const cand = list.map((p, i) => i).filter((i) => !info[list[i].s].mine && (info[list[i].s].role === 'hedge' || ['QQQ', 'USMV', 'EFA', 'XLV'].includes(list[i].s)));
    const capOf = (i) => (T_one(i) ? 0.1 : info[list[i].s].mine ? 1 : info[list[i].s].cover ? 0.1 : 0.2); let pool = mine.slice();
    const G1 = C.columns(A, 12, 2500), val = (ix) => { const G = ix.map((i) => G1[i]), w = C.lossLimited(G, g.limit, { hi: ix.map(capOf), iters: 60, bis: 7 }).w, r = C.port(G, w); let v = 0; for (const x of r) v += Math.log(Math.max(1 + x, 0.02)); return v / r.length; };
    for (let step = 0, base = val(pool); step < 4; step++) { let b = -1, bv = base + 0.0005; for (const i of cand) if (!pool.includes(i)) { const v = val(pool.concat(i)); if (v > bv) { bv = v; b = i; } } if (b < 0) break; pool = pool.concat(b); base = bv; }
    const R2 = C.methods(pool.map((i) => A[i]), pool.map((i) => meta[i]), g.limit, Object.assign({}, mo, { hi: pool.map(capOf), shift: C.shifter(cal, pool.map((i) => list[i])) }));
    const w2 = new Float64Array(list.length), ci = meta.findIndex((m) => m.cash); pool.forEach((i, j) => { w2[i] = R2.w.resampled[j]; });
    // slivers under 1% help nobody and go to bills
    for (let i = 0; i < w2.length; i++) if (w2[i] > 0 && w2[i] < 0.01 && i !== ci) { w2[ci] += w2[i]; w2[i] = 0; }
    goals[g.id].wider = w2; mixes.push({ id: g.id + ':wider', w: w2 });
  }
  const eq = new Float64Array(list.length); mine.forEach((i) => { eq[i] = 1 / n7; }); mixes.push({ id: 'even', w: eq });
  const sp = new Float64Array(list.length); sp[list.findIndex((p) => p.s === 'SPY')] = 1; mixes.push({ id: 'spy', w: sp });
  const t1 = tick();
  // the long run: every path new, seven holdings and every mix, three horizons
  const used = list.map((_, i) => info[list[i].s].mine || mixes.some((m) => m.w[i] > 0)), HA = list.map((_, i) => (used[i] ? M.HM.map(() => new C.Hist()) : null)), HX = mixes.map(() => M.HM.map(() => new C.Hist())), dd = mixes.map(() => new C.Hist());
  let paths = 0; const chunk = 20000, want = opts.paths || 1000000, stop = opts.stopAt || Infinity;
  while (paths < want && tick() < stop) {
    const s = C.simulate(cal, chunk, C.hash('run' + seed + ':' + paths)), B = list.map((p, i) => (used[i] ? C.asset(cal, s, p, paths + 1) : null));
    for (let i = 0; i < list.length; i++) if (used[i]) M.HM.forEach((h, q) => HA[i][q].add(C.growthAt(B[i], h)));
    mixes.forEach((m, x) => { const bl = blend(B, m.w); M.HM.forEach((h, q) => HX[x][q].add(C.growthAt(bl, h))); dd[x].add(C.maxDrop(bl)); });
    paths += chunk;
  }
  const cg = M.HM.map((h) => Math.exp(cash * h / 12));
  // assets outside the long run are read from the pilot paths
  const reads = list.map((p, i) => M.HM.map((h, q) => rd(used[i] ? HA[i][q].read(cg[q]) : C.read(C.growthAt(A[i], h), cg[q]))));
  const mixReads = {}; mixes.forEach((m, x) => { const f = dd[x]; mixReads[m.id] = { h: M.HM.map((h, q) => rd(HX[x][q].read(cg[q]))), fall: { mid: r4(1 - f.at(0.5)), bad: r4(1 - f.at(0.1)), worst: r4(1 - f.at(0.05)) } }; });
  return { A, meta, mine, mixes, goals, reads, mixReads, paths, pilot: opts.pilot || 20000, seconds: [t1 - t0, tick() - t1], cov7: C.covOf(A7, 12), eq };
}
function blend(B, w) { let N = 0; for (const b of B) if (b) { N = b.length; break; } const o = new Float64Array(N); for (let i = 0; i < B.length; i++) { const x = w[i], a = B[i]; if (!x || !a) continue; for (let k = 0; k < N; k++) o[k] += x * a[k]; } return o; }

/* how far the suggested mix falls behind when an input is wrong: each error is tried on every method's mix, answers are average yearly growth lost against the best mix for that world */
function wrongInputs(ctx, T, goal) {
  const { cal, list } = ctx, L7 = T.mine.map((i) => list[i]), m7 = T.mine.map((i) => T.meta[i]), hi = m7.map((m) => (m.one ? 0.1 : 1)), limit = GOALS.find((g) => g.id === goal).limit;
  const tries = [['Coins earn nothing extra', (c) => { c.prem.m[7] = 0; c.prem.m[8] = 0; }], ['Coins earn twice as much', (c) => { c.prem.m[7] *= 2; c.prem.m[8] *= 2; }], ['Stocks earn half', (c) => { c.prem.m[0] *= 0.5; c.prem.m[1] *= 0.5; }], ['Every swing a third larger', (c) => { c.vol = c.vol.map((v) => v * 1.33); c.volW = c.volW.map((v) => v * 1.33); }], ['Crisis starts now', (c) => { c.now = [0, 0, 1]; }]];
  const names = ['steady', 'resampled', 'riskparity', 'hrp', 'bl', 'limited', 'equal'], out = [];
  for (const [n, f] of tries) {
    const c = JSON.parse(JSON.stringify(cal)); f(c); const s = C.simulate(c, 8000, 91), A = L7.map((p) => C.asset(c, s, p, 91)), row = { n, r: {} };
    const best = C.lossLimited(C.columns(A, 12, 4000), limit, { hi }).w, gr = (w) => { const g = C.growthAt(C.blend(A, w), 12); let t = 0; for (const x of g) t += Math.log(Math.max(x, 0.02)); return t / g.length; }, gb = gr(best);
    for (const k of names) { const w = T.mine.map((i) => T.goals[goal].w[k][i]), y = C.read(C.growthAt(C.blend(A, w), 12), Math.exp(cal.cash)); row.r[k] = { lag: r4(gr(w) - gb), es: r4(y.es) }; }
    out.push(row);
  }
  return out;
}

/* what each holding and mix does in each scenario: middle and an 80% range */
function scenarioReads(ctx, T, scen, n) {
  const { cal, list } = ctx, pick = T.mixes.filter((m) => /:steady$|:wider$|^even$|^spy$/.test(m.id));
  return scen.map((s) => {
    const sim = C.shockDraws(cal, s.shock, s.months, n || 4000, 17, s.state, s.lean), G = list.map((p) => C.assetShock(cal, sim, p, 3)), q3 = (g) => { const x = C.sorted(g); return [r3(C.q(x, 0.5) - 1), r3(C.q(x, 0.1) - 1), r3(C.q(x, 0.9) - 1)]; };
    const o = { id: s.id, a: {}, x: {}, moves: sim.mu.map(r4) }; list.forEach((p, i) => { o.a[p.s] = q3(G[i]); });
    pick.forEach((m) => { const g = new Float64Array(sim.n); list.forEach((p, i) => { const w = m.w[i]; if (w) for (let k = 0; k < sim.n; k++) g[k] += w * G[i][k]; }); o.x[m.id] = q3(g); }); return o;
  });
}
/* real stretches of the past, week by week: the asset's own prices where it existed as the business it is now, otherwise nothing (the page fills the gap from the model and says so) */
function replays(d, info) {
  const btc = d.fw[7]; let pk = -1e9, at = 0, lv = 0; for (let t = 0; t < btc.length; t++) { if (btc[t] == null) continue; lv += btc[t]; if (lv >= pk) { pk = lv; at = t; } }
  return REPLAYS.map((r) => { const a = r.a || d.weeks[at], b = r.b || d.weeks[d.weeks.length - 1], w = windowMoves(d, a, b); if (!w) return null; const own = {}; for (const s in info) { const y = series(d, s); let t = 0, ok = true; for (let i = w.from; i <= w.to; i++) { if (y[i] == null) { ok = false; break; } t += y[i]; } own[s] = ok ? r4(Math.exp(t) - 1) : null; } return { id: r.id, n: r.n, a, b, weeks: w.weeks, moves: w.m.map(r4), own }; }).filter(Boolean);
}
/* weekly log returns of an asset since it became what it is now */
function series(d, s) {
  const a = SEVEN.find((x) => x.s === s) || EXTRAS.find((x) => x.s === s); if (a && a.kind === 'cash') return d.cashW; if (a && a.i != null) return d.fw[a.i];
  const since = co.ANCHOR[s] ? co.ANCHOR[s].since : null; return d.wk[s].map((x, t) => (since && d.weeks[t] <= since ? null : x));
}

/* links between the holdings from real weekly prices, and how often they crash together */
function links(d, syms) {
  const Y = syms.map((s) => series(d, s)), n = syms.length, corr = [], tail = [], weeks = [];
  for (let i = 0; i < n; i++) { corr.push([]); tail.push([]); weeks.push([]); for (let j = 0; j < n; j++) {
    const a = [], b = []; for (let t = Math.max(0, d.weeks.length - 260); t < d.weeks.length; t++) if (Y[i][t] != null && Y[j][t] != null) { a.push(Y[i][t]); b.push(Y[j][t]); }
    let c = null; if (a.length >= 26) { const ma = C.mean(a), mb = C.mean(b); let x = 0, y = 0, z = 0; for (let k = 0; k < a.length; k++) { x += (a[k] - ma) * (b[k] - mb); y += (a[k] - ma) ** 2; z += (b[k] - mb) ** 2; } c = x / Math.sqrt(y * z + 1e-30); }
    corr[i].push(i === j ? 1 : r3(c)); weeks[i].push(a.length); const td = C.tailDep(a, b, 0.1); tail[i].push(i === j ? 1 : r3(td.v)); } }
  return { s: syms, corr, tail, weeks };
}

/* how the hedges did when stocks and coins really fell */
const FALLS = [['2008-05-16', '2008-11-21', 'Financial crisis'], ['2011-04-29', '2011-09-30', 'Euro debt scare'], ['2018-09-21', '2018-12-21', 'Late 2018'], ['2020-02-14', '2020-03-20', 'Covid shutdown'], ['2022-01-07', '2022-10-14', '2022 rate rises'], ['2025-10-03', null, 'Coins since October 2025']];
function hedgeTests(d) {
  const syms = ['SPY', 'BTC', 'ETH'].concat(EXTRAS.filter((e) => e.role === 'hedge').map((e) => e.s)).filter((s) => ['SPY', 'BTC', 'ETH'].includes(s) || d.wk[s]);
  const cols = FALLS.map((f) => { const w = windowMoves(d, f[0], f[1] || d.weeks[d.weeks.length - 1]); return { n: f[2], a: f[0], b: f[1] || d.weeks[d.weeks.length - 1], r: syms.map((s) => { const y = series(d, s); let t = 0; for (let i = w.from; i <= w.to; i++) { if (y[i] == null) return null; t += y[i]; } return r3(Math.exp(t) - 1); }) }; });
  // in the worst tenth of weeks for the S&P 500 and for bitcoin, the average week of each
  const worst = (i) => { const f = d.fw[i], x = f.map((v, t) => [v, t]).filter((v) => v[0] != null && (i < 7 || d.weeks[v[1]] >= '2017-12-18')).sort((a, b) => a[0] - b[0]); return x.slice(0, Math.round(x.length / 10)).map((v) => v[1]); };
  const wk = { SPX: worst(0), BTC: worst(7) }, avg = {}; for (const k in wk) avg[k] = syms.map((s) => { const y = series(d, s), v = wk[k].map((t) => y[t]).filter((x) => x != null); return v.length >= 8 ? { v: r4(Math.exp(C.mean(v)) - 1), n: v.length } : null; });
  return { s: syms, cols, avg };
}
module.exports = { C, M, co, SEVEN, EXTRAS, GOALS, METHODS, SCEN, scenarios, assets, today, wrongInputs, scenarioReads, replays, series, links, hedgeTests, windowMoves, slim, r3, r4, PREM, small };
