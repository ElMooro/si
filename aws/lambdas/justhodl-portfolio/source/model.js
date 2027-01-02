'use strict';
/* Return assumptions, today's calibration and the past-data tests. Pure functions on weekly records; see jh-portfolio-core.js for the model. */
const C = require('./jh-portfolio-core.js');
const { K, FACTORS } = C;
const W = 52;
const COIN_ERA = '2017-12-18';                         // first full week of CME bitcoin futures: earlier coin returns came from a market no one could buy the way they can now
const PRIOR_SR = 0.2;                                  // yearly reward per unit of risk may sit this far from what its S&P 500 link implies

/* yearly arithmetic return over bills for each factor: a starting point from theory, moved towards the record by how long the record is */
function premiums(fw, cashW, weeks, vol, R0, o) {
  const m = [], s = [], parts = [];
  for (let i = 0; i < K; i++) {
    const x = []; for (let t = 0; t < weeks.length; t++) if ((i < 7 || weeks[t] >= COIN_ERA) && fw[i][t] != null) x.push(fw[i][t] - (cashW[t] || 0));
    const yrs = Math.max(0.5, x.length / W), sv = C.sd(x) * Math.sqrt(W), hist = C.mean(x) * W + sv * sv / 2;
    let prior, ps = PRIOR_SR * vol[i];
    if (i === 0) { prior = o.erp; ps = 0.015; } else if (i === 2) prior = o.term; else if (i === 4) { prior = 0; ps = 0.1 * vol[i]; } else prior = R0[i][0] * vol[i] / vol[0] * m[0];
    const se = vol[i] / Math.sqrt(yrs), w = ps * ps / (ps * ps + se * se), mm = prior + w * (hist - prior);
    m.push(mm); s.push(Math.sqrt(1 - w) * ps); parts.push({ f: FACTORS[i], start: prior, record: hist, years: yrs, weight: w, m: mm, s: Math.sqrt(1 - w) * ps });
  }
  return { m, s, parts };
}
/* volatility of the last months, newest weeks first in weight (half-life 6 weeks) */
function nowVols(fw) {
  return fw.map((f) => { let a = 0, b = 0; for (let j = 1; j <= 26 && j <= f.length; j++) { const w = Math.pow(0.5, j / 6), x = f[f.length - j]; if (x != null) { a += w * x * x; b += w; } } return b ? Math.sqrt(a / b * W) : null; });
}
/* a factor too young to read stands in as the S&P 500 plus noise, and is never offered as an asset */
function patch(fw) {
  const rng = new C.Rng(4), ok = [];
  const out = fw.map((f, i) => { let n = 0; for (const x of f) if (x != null) n++; ok.push(n >= (i >= 7 ? 104 : 156)); return n >= 60 ? f : fw[0].map((x) => (x == null ? null : x + 0.01 * rng.n())); });
  return { fw: out, ok };
}
function calibrateAt(fw, cashW, weeks, o) {
  const zero = { m: new Array(K).fill(0), s: new Array(K).fill(0) }, cash = o.cash;
  const pre = C.calibrate(fw, zero, { cash, iters: o.iters }), pm = premiums(fw, cashW, weeks, pre.vol, pre.R0, o);
  // the premiums and today's volatility change nothing else in the calibration, so they are set on the first pass's result
  const cal = pre; cal.prem = { m: pm.m, s: pm.s }; cal.tilt = o.tilt || null;
  const nv = nowVols(fw), rep = [0, 2, 7];
  cal.h0 = [0, 1, 2].map((g) => { let k = 0; for (let s = 0; s < 3; s++) k += cal.now[s] * cal.ks[s][rep[g]] * cal.ks[s][rep[g]]; return nv[rep[g]] ? C.clamp(0.8 * Math.log(nv[rep[g]] / (cal.vol[rep[g]] * Math.sqrt(k))), -2 * cal.waves[g], 2 * cal.waves[g]) : 0; });
  return { cal, pm, nowVol: nv };
}
const fac = (s, i, fee) => ({ s, kind: 'factor', b: FACTORS.map((_, j) => (j === i ? 1 : 0)), own: 0, a: 0, aS: 0, fee: fee || 0 });

/* ------------------------------------------------------------------ month by month through the past, using only what was known then */
const HM = [1, 3, 12], QS = [0.1, 0.5, 0.9];
const pin = (y, qv, p) => (y >= qv ? p * (y - qv) : (1 - p) * (qv - y));
const LIST = [['SPX', 0], ['NDX', 1], ['UST', 2], ['GOLD', 3], ['BTC', 7], ['ETH', 8]];

/* one month: d = {weeks, fw, cashW, erpAt(date), termAt(t), extra: {MSTR: {y, since}}}, t = index of the last known week */
function monthStep(d, t, o) {
  const cut = (a) => a.slice(0, t + 1), P = patch(d.fw.map(cut)), weeks = cut(d.weeks), cashW = cut(d.cashW), cash = (d.cashW[t] || 0) * W;
  const { cal } = calibrateAt(P.fw, cashW, weeks, { cash, erp: d.erpAt(d.weeks[t]), term: d.termAt(t), iters: 30 });
  const sim = C.simulate(cal, o.n || 2400, C.hash(d.weeks[t])), out = { d: d.weeks[t], now: cal.now.map((x) => +x.toFixed(3)), f: {}, w: {} };
  // forecasts
  for (const [s, i] of LIST) {
    if (!P.ok[i]) continue; const a = C.asset(cal, sim, fac(s, i), 1), row = [];
    for (const h of HM) {
      const g = C.sorted(C.growthAt(a, h)), wk = Math.round(h * W / 12); let lo = 0; while (lo < g.length && g[lo] < 1) lo++;
      // two plain rivals: the asset's own past returns over the same span, and no change beyond its average
      const past = []; for (let e = wk; e <= t + 1; e++) { let x = 0, ok = true; for (let j = e - wk; j < e; j++) { const v = d.fw[i][j]; if (v == null) { ok = false; break; } x += v; } if (ok) past.push(x); }
      const ps = C.sorted(past); let bl = 0; while (bl < ps.length && ps[bl] < 0) bl++;
      let y = 0, known = t + wk < d.weeks.length; if (known) for (let j = t + 1; j <= t + wk; j++) { const v = d.fw[i][j]; if (v == null) { known = false; break; } y += v; }
      row.push({ q: QS.map((p) => +Math.log(C.q(g, p)).toFixed(4)), p: +(lo / g.length).toFixed(3), b: QS.map((p) => +C.q(ps, p).toFixed(4)), bp: +(bl / Math.max(1, ps.length)).toFixed(3), y: known ? +y.toFixed(4) : null });
    }
    out.f[s] = row;
  }
  // allocations, for both menus
  for (const menu of Object.keys(d.menus)) {
    const L = [], meta = [];
    for (const m of d.menus[menu]) {
      if (m.cash) { L.push({ s: m.s, kind: 'cash' }); meta.push({ s: m.s, cash: true }); continue; }
      if (m.i != null) { if (!P.ok[m.i]) continue; L.push(fac(m.s, m.i)); meta.push({ s: m.s }); continue; }
      const y = d.extra[m.s].map((x, j) => (j > t || d.weeks[j] < m.since ? null : x)).slice(0, t + 1); let n = 0; for (const x of y) if (x != null) n++; if (n < 52) continue;
      const p = C.describe(m.s, y, P.fw, cal, { cls: 'stock', cashW, min: 40 }); if (!p) continue; L.push(p); meta.push({ s: m.s, one: true });
    }
    const A = L.map((p) => C.asset(cal, sim, p, 7)), hi = meta.map((m) => (m.one ? 0.1 : 1));
    const M = C.methods(A, meta, o.limit || 0.2, { take: o.take || 1200, slices: 8, iters: 50, bis: 7, hi, shift: C.shifter(cal, L) });
    out.w[menu] = { s: meta.map((m) => m.s), w: {} }; for (const k in M.w) out.w[menu].w[k] = Array.from(M.w[k]).map((x) => +x.toFixed(3));
  }
  return out;
}
/* last week of every month */
function monthEnds(weeks, from) { const o = []; for (let t = 0; t < weeks.length; t++) if (weeks[t] >= from && (t === weeks.length - 1 ? false : weeks[t].slice(0, 7) !== weeks[t + 1].slice(0, 7))) o.push(t); return o; }

/* how the forecasts did: share of outcomes inside the 80% range, error against plain history, direction odds against the plain odds */
function gradeForecasts(rows, from, to) {
  const o = {};
  for (const [s] of LIST) {
    const r = []; for (let h = 0; h < 3; h++) {
      let n = 0, inn = 0, below = 0, pm = 0, pb = 0, bm = 0, bb = 0, inb = 0, em = 0, eb = 0;
      for (const x of rows) { if (x.d < from || x.d >= to || !x.f[s]) continue; const c = x.f[s][h]; if (c.y == null) continue; n++; if (c.y >= c.q[0] && c.y <= c.q[2]) inn++; if (c.y >= c.b[0] && c.y <= c.b[2]) inb++; if (c.y < c.q[0]) below++; for (let k = 0; k < 3; k++) { pm += pin(c.y, c.q[k], QS[k]); pb += pin(c.y, c.b[k], QS[k]); } const l = c.y < 0 ? 1 : 0; bm += (c.p - l) ** 2; bb += (c.bp - l) ** 2; em += Math.abs(c.y - c.q[1]); eb += Math.abs(c.y - c.b[1]); }
      r.push(n >= 24 ? { n, cover: inn / n, coverPlain: inb / n, under: below / n, range: 1 - pm / pb, odds: 1 - bm / bb, middle: 1 - em / eb, apart: Math.floor(n / Math.max(1, HM[h])) } : null);
    }
    o[s] = r;
  }
  return o;
}
/* growth of each method on real weekly returns: weights set at a month's end, held to the next, costs on what is traded */
function walk(d, rows, menu, cost) {
  const at = {}; rows.forEach((r) => { if (r.w[menu]) at[r.d] = r.w[menu]; });
  const ret = (s, t) => { if (s === 'BILL') return Math.exp(d.cashW[t]) - 1; const m = d.menus[menu].find((x) => x.s === s), v = m.i != null ? d.fw[m.i][t] : d.extra[s][t]; return v == null ? 0 : Math.exp(v) - 1; };
  const first = rows.find((r) => r.w[menu]); if (!first) return null; const t0 = d.weeks.indexOf(first.d), names = Object.keys(first.w[menu].w), out = {}, dates = [];
  const sixty = { SPY: 0.6, IEF: 0.4 }, books = {}; names.concat(['spx', 'sixty']).forEach((k) => { books[k] = { h: {}, v: 1, turn: 0 }; out[k] = [1]; });
  dates.push(d.weeks[t0]); let equal = null;
  for (let t = t0; t < d.weeks.length; t++) {
    if (t > t0) {
      for (const k in books) { const b = books[k]; let g = 0; for (const s in b.h) { const r = k === 'spx' ? Math.exp(d.fw[0][t]) - 1 : k === 'sixty' ? Math.exp(d.fw[s === 'SPY' ? 0 : 2][t]) - 1 : ret(s, t); b.h[s] *= 1 + r; g += b.h[s]; } b.v = g; out[k].push(g); }
      dates.push(d.weeks[t]);
    }
    const a = at[d.weeks[t]]; if (!a) continue;
    for (const k in books) {
      const b = books[k], tgt = {}; if (k === 'spx') tgt.SPX = 1; else if (k === 'sixty') Object.assign(tgt, sixty); else a.s.forEach((s, i) => { const w = a.w[k][i]; if (w > 0.0005) tgt[s] = w; });
      let c = 0; const all = new Set(Object.keys(tgt).concat(Object.keys(b.h))); for (const s of all) { const x = Math.abs((tgt[s] || 0) * b.v - (b.h[s] || 0)); b.turn += x / b.v; c += x * (cost[s] == null ? 0.001 : cost[s]); }
      if (t === t0) c = 0; b.v -= c; b.h = {}; for (const s in tgt) b.h[s] = tgt[s] * b.v;
    }
  }
  const turn = {}; for (const k in books) turn[k] = books[k].turn / ((d.weeks.length - t0) / W);
  return { d: dates, g: out, turn, t0 };
}
function stats(d, dates, g, from, to) {
  let a = -1, b = -1; for (let i = 0; i < dates.length; i++) { if (a < 0 && dates[i] >= from) a = i; if (dates[i] < to) b = i; } if (a < 0 || b - a < 100) return null;
  const x = [], e = []; let pk = g[a], dd = 0; const off = d.weeks.indexOf(dates[0]);
  for (let i = a + 1; i <= b; i++) { const r = g[i] / g[i - 1] - 1; x.push(r); e.push(r - (Math.exp(d.cashW[off + i] || 0) - 1)); pk = Math.max(pk, g[i]); dd = Math.min(dd, g[i] / pk - 1); }
  const y = []; for (let i = a + 52; i <= b; i++) y.push(g[i] / g[i - 52] - 1); y.sort((p, q) => p - q);
  return { cagr: Math.pow(g[b] / g[a], W / (b - a)) - 1, vol: C.sd(x) * Math.sqrt(W), sharpe: C.mean(e) / C.sd(e) * Math.sqrt(W), mdd: dd, worstYear: y.length ? y[0] : null, es: y.length > 40 ? C.tailMean(y, 0.05) : null, years: (b - a) / W };
}
/* outcomes that were still open when a month was written */
function fill(d, rows) {
  const ix = new Map(d.weeks.map((w, i) => [w, i])); let n = 0;
  for (const r of rows) { const t = ix.get(r.d); if (t == null) continue; for (const [s, i] of LIST) if (r.f[s]) HM.forEach((h, k) => { const c = r.f[s][k], wk = Math.round(h * W / 12); if (c.y != null || t + wk >= d.weeks.length) return; let y = 0; for (let j = t + 1; j <= t + wk; j++) { const v = d.fw[i][j]; if (v == null) return; y += v; } c.y = +y.toFixed(4); n++; }); }
  return n;
}
module.exports = { C, premiums, fill, nowVols, calibrateAt, fac, monthStep, monthEnds, gradeForecasts, walk, stats, LIST, HM };
