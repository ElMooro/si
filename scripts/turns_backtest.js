#!/usr/bin/env node
/* Backtest of jh-chart-turns.js on the exact bars chart.html draws.
 *   node scripts/turns_backtest.js [--write]
 * Inputs: aws/ops/reports/8011-pattern-bars.json.gz (85 symbols, daily OHLCV, as window.jhKlines returned them),
 *         aws/ops/reports/8120-turn-inputs.json.gz (FRED and Cboe series through the chart's data proxy).
 * Method: turning points = 10% zigzag on S&P 500 closes (scaled up by each stock's own volatility for single names).
 *   top signal right    = a top within 10 sessions before to 63 sessions after the signal
 *   bottom signal right = a bottom within 10 sessions after to 25 sessions before the signal
 *   trend switch right  = price 126 sessions later moved the switch's way
 * Each study's settings are picked on 1996-2012 only (grid below), then the same settings are scored on 2013 onward.
 * --write puts the chosen settings and the scores into jh-chart-turns.js (P and STATS) and docs/audit/2026-12-16/turns-backtest.json. */
"use strict";
const fs = require("fs"), zlib = require("zlib"), path = require("path");
const ROOT = path.resolve(__dirname, "..");
const T = require(path.join(ROOT, "jh-chart-turns.js"));
const WRITE = process.argv.includes("--write");

const D0 = Date.UTC(1996, 0, 1) / 1000, SPLIT = Date.UTC(2013, 0, 1) / 1000, END = Date.UTC(2100, 0, 1) / 1000;
const bars8011 = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(ROOT, "aws/ops/reports/8011-pattern-bars.json.gz")))).bars;
function own(sym) {
  const d = bars8011[sym]; if (!d) return null;
  return d.t.map((t, i) => ({ time: t * 86400, open: d.o[i], high: d.h[i], low: d.l[i], close: d.c[i], volume: d.v[i] }));
}
/* ---- 8120 inputs: parse whatever the proxy answered into [{time,value}] ---- */
let inputs = {};
const f8120 = path.join(ROOT, "aws/ops/reports/8120-turn-inputs.json.gz");
if (fs.existsSync(f8120)) inputs = JSON.parse(zlib.gunzipSync(fs.readFileSync(f8120)));
function tsOf(x) {
  if (typeof x === "number") return x > 1e11 ? Math.floor(x / 1000) : x;
  if (typeof x === "string") { const t = Date.parse(x.length === 10 ? x + "T00:00:00Z" : x); return isFinite(t) ? Math.floor(t / 1000) : null; }
  if (x && typeof x === "object" && "year" in x) return Date.UTC(x.year, x.month - 1, x.day) / 1000;
  return null;
}
function parseSeries(name) {
  const r = inputs[name]; if (!r || r.status !== 200) return null;
  let js; try { js = JSON.parse(r.body); } catch (e) { return null; }
  const rows = js.bars || js.obs || js.observations || js.data || js.d || js.points || (Array.isArray(js) ? js : null);
  if (!Array.isArray(rows)) return null;
  const out = [];
  for (const p of rows) {
    let t, v;
    if (Array.isArray(p)) { t = tsOf(p[0]); v = +p[p.length > 2 ? 4 : 1]; if (p.length === 2) v = +p[1]; }
    else { t = tsOf(p.time != null ? p.time : p.date != null ? p.date : p.t); v = p.close != null ? +p.close : p.value != null ? +p.value : p.v != null ? +p.v : p.c != null ? +p.c : NaN; }
    if (t != null && isFinite(v) && v !== 0 || (isFinite(v) && t != null && name.indexOf("T10Y3M") >= 0)) out.push({ time: t, value: v });
  }
  out.sort((a, b) => a.time - b.time);
  return out.length > 200 ? out : null;
}
function pick(names) { for (const n of names) { const s = parseSeries(n); if (s) return { s, src: n }; } return null; }
function splice(primary, backup) { /* backup before the primary starts (e.g. Baa before ICE high yield), scaled to meet it */
  if (!primary) return backup; if (!backup) return primary;
  const p0 = primary.s[0].time, bk = backup.s.filter(x => x.time < p0);
  if (!bk.length) return primary;
  const at = backup.s.find(x => x.time >= p0); const k = at ? primary.s[0].value / at.value : 1;
  return { s: bk.map(x => ({ time: x.time, value: x.value * k })).concat(primary.s), src: backup.src + " (scaled) then " + primary.src };
}
const MK = {
  vix: pick(["series:FRED:VIXCLS", "yf:^VIX", "fred:VIXCLS"]),
  vix3m: pick(["series:FRED:VXVCLS", "yf:^VIX3M", "yf:^VXV", "fred:VXVCLS"]),
  hy: pick(["series:FRED:BAMLH0A0HYM2", "fred:BAMLH0A0HYM2"]),
  baa: pick(["series:FRED:BAA10Y", "fred:BAA10Y"]),
  ew: pick(["yf:^SPXEW", "yf:RSP"]),
  rut: pick(["yf:^RUT"])
};
if (!MK.rut && bars8011.IWM) MK.rut = { s: own("IWM").map(x => ({ time: x.time, value: x.close })), src: "IWM (8011)" };
MK.util = bars8011.XLU ? { s: own("XLU").map(x => ({ time: x.time, value: x.close })), src: "XLU (8011)" } : null;
MK.credit = MK.hy && MK.hy.s[0].time <= Date.UTC(1997, 6, 1) / 1000 ? MK.hy : splice(MK.hy, MK.baa);

const SPX = own("^GSPC");
function annVol(b) { const r = []; for (let i = 1; i < b.length; i++) if (b[i].time >= D0) r.push(Math.log(b[i].close / b[i - 1].close)); const m = r.reduce((a, x) => a + x, 0) / r.length; return Math.sqrt(r.reduce((a, x) => a + (x - m) * (x - m), 0) / r.length * 252); }
const SPXVOL = annVol(SPX);
function thFor(b) { return Math.min(0.30, Math.max(0.10, 0.10 * annVol(b) / SPXVOL)); }
const SIDE = { top: { before: 10, after: 63 }, bottom: { before: 10, after: 25 }, rev: {} };
function sc(b, events, side, from, to, th) { return T.score(b, events, side, Object.assign({ th: th || 0.10, from, to, h: 126 }, SIDE[side] || {})); }
function mergeRev(list) {
  const g = { un: 0, ur: 0, dn: 0, dr: 0, bu: 0, bd: 0, w: 0 };
  for (const s of list) { if (!s || !s.n) continue; g.un += s.up_n; g.ur += Math.round((s.up_pct || 0) * s.up_n / 100); g.dn += s.down_n; g.dr += Math.round((s.down_pct || 0) * s.down_n / 100); g.bu += (s.base_up || 0) * s.n; g.bd += (s.base_down || 0) * s.n; g.w += s.n; }
  const pc = (a, b) => b ? Math.round(100 * a / b) : null;
  return { n: g.un + g.dn, right: g.ur + g.dr, pct: pc(g.ur + g.dr, g.un + g.dn), up_n: g.un, up_pct: pc(g.ur, g.un), down_n: g.dn, down_pct: pc(g.dr, g.dn), base_up: g.w ? Math.round(g.bu / g.w) : null, base_down: g.w ? Math.round(g.bd / g.w) : null };
}
function merge(list) { /* pool scores over many symbols */
  const o = { n: 0, right: 0, turns: 0, caught: 0, baseW: 0, baseN: 0, leads: [] };
  for (const s of list) { if (!s || !s.n && !s.turns) continue; o.n += s.n; o.right += s.right; o.turns += s.turns || 0; o.caught += s.caught || 0; if (s.base != null) { o.baseW += s.base * (s.n || 0); o.baseN += s.n || 0; } if (s.lead_med != null) o.leads.push(s.lead_med); }
  o.leads.sort((a, b) => a - b);
  return { n: o.n, right: o.right, pct: o.n ? Math.round(100 * o.right / o.n) : null, turns: o.turns, caught: o.caught, base: o.baseN ? Math.round(o.baseW / o.baseN) : null, lead_med: o.leads.length ? o.leads[o.leads.length >> 1] : null };
}
function objective(s, side) {
  if (!s || s.n < 4) return -1;
  if (side === "rev") { const eu = s.up_n ? (s.up_pct - s.base_up) : 0, ed = s.down_n ? (s.down_pct - s.base_down) : 0; return (eu + ed) / 2 * Math.sqrt(s.n) / Math.sqrt(1 + s.n / 20); }
  const prec = s.right / s.n, rec = s.turns ? s.caught / s.turns : 0;
  return prec * Math.sqrt(rec);
}
function grid(spec) { /* {a:[..], b:[..]} -> list of objects */
  let out = [{}];
  for (const k of Object.keys(spec)) { const nx = []; for (const o of out) for (const v of spec[k]) nx.push(Object.assign({}, o, { [k]: v })); out = nx; }
  return out;
}
const GRIDS = {
  dist: grid({ k: [4, 5, 6, 7], near: [0.03, 0.05, 0.08], gap: [30] }),
  obvd: grid({ n: [42, 63, 126], sep: [5, 10, 20], gap: [30] }),
  vixd: grid({ rise: [0.25, 0.35, 0.5, 0.7], near: [0.02, 0.04], gap: [30] }),
  credt: grid({ widen: [0.1, 0.15, 0.2, 0.3, 0.4], near: [0.03, 0.05, 0.08], gap: [60] }),
  ewd: grid({ near: [0.02, 0.04], lag: [0.01, 0.02, 0.04, 0.06], gap: [30] }),
  ftd: grid({ decl: [0.07, 0.10, 0.15], gain: [0.0125, 0.015, 0.017], maxDay: [25] }),
  vixs: grid({ over: [1.15, 1.3, 1.5], gap: [20] }),
  vixt: grid({ inv: [1.0, 1.05], back: [0.9, 0.95, 1.0], gap: [20] }),
  credb: grid({ stress: [1.2, 1.35, 1.5, 1.8], off: [0.05, 0.1, 0.15], gap: [60] }),
  faber: grid({ n: [8, 10, 12], mom: [0, 1] }),
  rutd: grid({ near: [0.02, 0.04], lag: [0.02, 0.04, 0.06, 0.08], gap: [30] }),
  defl: grid({ near: [0.02, 0.04], lead: [0.03, 0.05, 0.08, 0.12], gap: [30] }),
  wmacd: grid({ look: [26, 52], sep: [4, 8, 13], gap: [4, 8, 13] }),
  wrsi: grid({ lo: [25, 30, 35], up: [3, 5, 8] })
};

/* keep a study only when it beat chance over the whole record by a clear margin AND beat chance on the years the tuning never saw */
function shipOk(r, side) {
  const a = r.all, t = r.test; if (!a || !t || a.n < 5 || !t.n) return false;
  if (side === "rev") return a.up_pct > a.base_up && a.down_pct > a.base_down && t.pct >= 50;
  return a.pct >= 1.3 * a.base && t.pct > t.base;
}
/* ROC trend switch: tuned on Bitcoin 2014-2020, checked on Bitcoin 2021-2026, then the same rule on the S&P 500 and the basket */
function rocStudy(d) {
  const btc = own("BTC-USD"), B0 = 0, BS = Date.UTC(2021, 0, 1) / 1000;
  const scb = (r, from, to) => T.score(r.bars, r.events, "rev", { th: 0.30, after: 63, from, to });
  let best = null;
  for (const o of grid({ mode: ["swing"], p: [252, 365], s: [21, 30], band: [15, 20, 25, 30, 40], conf: [1], cma: [0, 21, 50, 100] })) {
    const r = T.roct(btc, Object.assign({ f: 1 }, o)), s = scb(r, B0, BS - 1), v = objective(s, "rev");
    if (!best || v > best.v) best = { v, o };
  }
  const o = best.o, r = T.roct(btc, Object.assign({ f: 1 }, o));
  const res = { settings: o, basis: "Bitcoin daily since 2014 (tuned 2014-2020, checked 2021-2026)", train: scb(r, B0, BS - 1), test: scb(r, BS, END), all: scb(r, B0, END),
    last_events: r.events.slice(-8).map(e => new Date(e.time * 1000).toISOString().slice(0, 10) + " " + e.text) };
  const ro = T.run("troct", SPX, {}, o); res.spx = sc(ro.bars, ro.events, "rev", D0, END);
  const per = [];
  for (const sym of Object.keys(bars8011)) { if (sym === "BTC-USD") continue; const b = own(sym); if (!b || b.length < 600) continue; const rr = T.run("troct", b, {}, o); if (rr) per.push(sc(rr.bars, rr.events, "rev", D0, END, thFor(b))); }
  res.basket = mergeRev(per); res.basket.symbols = per.length;
  res.ok = shipOk(res, "rev");
  return res;
}
module.exports = { T, SPX, MK, sc, D0, SPLIT, END, own, bars8011, thFor, grid, objective, merge, mergeRev };
if (require.main === module) main();
function main() {
const OWN_SYMS = Object.keys(bars8011);
const result = {}, chosen = {};
for (const d of T.DEFS) {
  const key = d.key, side = d.side, market = d.needs !== "own";
  const mk = { spx: SPX }; for (const k of ["vix", "vix3m", "credit", "ew", "rut", "util"]) mk[k] = MK[k] && MK[k].s;
  if (market && !mk[d.needs]) { result[key] = { skipped: "no " + d.needs + " history" }; continue; }
  if (key === "roct") { result[key] = rocStudy(d); chosen[key] = result[key].settings; continue; }
  let best = null;
  for (const o of GRIDS[key]) {
    const r = T.run(d.id, SPX, mk, o); if (!r) continue;
    const s = sc(r.bars, r.events, side, D0, SPLIT - 1);
    const v = objective(s, side);
    if (!best || v > best.v) best = { v, o, s };
  }
  if (!best) { result[key] = { skipped: "no events" }; continue; }
  chosen[key] = best.o;
  const r = T.run(d.id, SPX, mk, best.o);
  const first = market ? (mk[d.needs][0].time) : SPX[0].time;
  const res = { settings: best.o, train: sc(r.bars, r.events, side, D0, SPLIT - 1), test: sc(r.bars, r.events, side, SPLIT, END), all: sc(r.bars, r.events, side, D0, END),
    basis: "S&P 500 daily since " + new Date(Math.max(first, D0) * 1000).toISOString().slice(0, 4) + (market ? " (" + (MK[d.needs] || {}).src + ")" : ""),
    last_events: r.events.slice(-8).map(e => new Date(e.time * 1000).toISOString().slice(0, 10) + " " + e.text) };
  if (!market) { /* own-bar studies: also every symbol in the basket, each scored on its own volatility-scaled turning points */
    const per = [];
    for (const sym of OWN_SYMS) { const b = own(sym); if (!b || b.length < 400) continue; const rr = T.run(d.id, b, {}, best.o); if (!rr) continue; per.push(sc(rr.bars, rr.events, side, D0, END, thFor(b))); }
    res.basket = side === "rev" ? mergeRev(per) : merge(per); res.basket.symbols = per.length;
  }
  res.ok = shipOk(res, side);
  result[key] = res;
}
function line(k, s) { if (!s || s.pct == null) return k + " -"; if (s.up_n != null) return k + " n=" + s.n + " right=" + s.pct + "% up " + s.up_pct + "% of " + s.up_n + " (any day " + s.base_up + "%) down " + s.down_pct + "% of " + s.down_n + " (any day " + s.base_down + "%)"; return k + " n=" + s.n + " right=" + s.pct + "% (any day " + (s.base != null ? s.base : s.base_up) + "%)" + (s.turns != null ? " caught " + s.caught + "/" + s.turns + " lead " + s.lead_med : ""); }
for (const k of Object.keys(result)) {
  const r = result[k];
  if (r.skipped) { console.log(k, "SKIPPED", r.skipped); continue; }
  console.log("== " + k + (r.ok ? " SHIP" : " drop"), JSON.stringify(r.settings), r.basis);
  if (r.spx) console.log("   " + line("S&P 500 (same rule)", r.spx));
  console.log("   " + line("train", r.train)); console.log("   " + line("test ", r.test)); console.log("   " + line("all  ", r.all));
  if (r.basket) console.log("   " + line("basket(" + r.basket.symbols + ")", r.basket));
  console.log("   last: " + r.last_events.join(" | "));
}
console.log("inputs:", Object.fromEntries(Object.entries(MK).map(([k, v]) => [k, v ? v.src + " " + new Date(v.s[0].time * 1000).toISOString().slice(0, 10) + ".." + new Date(v.s[v.s.length - 1].time * 1000).toISOString().slice(0, 10) + " n=" + v.s.length : null])));
if (WRITE) {
  const src = path.join(ROOT, "jh-chart-turns.js"); let js = fs.readFileSync(src, "utf8");
  const stats = {};
  for (const k of Object.keys(result)) { const r = result[k]; if (r.skipped) continue; stats[k] = { basis: r.basis, ok: r.ok, train: r.train, test: r.test, all: r.all, basket: r.basket || null, spx: r.spx || null }; }
  const P = Object.assign({}, T.P); for (const k of Object.keys(chosen)) P[k] = chosen[k];
  js = js.replace(/var P = \{[\s\S]*?\n  \};\n/, "var P = " + JSON.stringify(P, null, 0).replace(/\},"/g, "},\n    \"") + ";\n");
  js = js.replace(/var STATS = \{[\s\S]*?\};\n/, "var STATS = " + JSON.stringify(stats) + ";\n");
  fs.writeFileSync(src, js);
  const dir = path.join(ROOT, "docs/audit/2026-12-16"); fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(path.join(dir, "turns-backtest.json"), JSON.stringify({ generated: new Date().toISOString(), method: "see scripts/turns_backtest.js header", inputs: Object.fromEntries(Object.entries(MK).map(([k, v]) => [k, v ? v.src : null])), result }, null, 1));
  console.log("written");
}
}
