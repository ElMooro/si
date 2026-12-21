#!/usr/bin/env node
/* Tuning study for the red divergence shading on the RS line vs SPY (rollover) window (jh-chart-indyoy.js DIV).
   Khalid 2026-12-21: "In the RS line vs SPY (rollover) the big divergence between price on chart and rs line should be highlighted in red".
   Inputs: aws/ops/reports/8011-pattern-bars.json.gz (85 symbols as the chart reads them) + the ops 8888 bars (Bitcoin from 2009, Ether).
   Rules are picked on 1996-2010 and only checked on 2011-2026. Usage: node scripts/rs_divergence_study.js [8011.gz] [8888.gz] [--json out] */
'use strict';
const fs = require('fs'), zlib = require('zlib'), vm = require('vm'), path = require('path');
const R = path.join(__dirname, '..');
const box = { window: {} }; box.window.window = box.window;
vm.runInNewContext(fs.readFileSync(path.join(R, 'jh-chart-indyoy.js'), 'utf8'), box.window);
const Y = box.window.JHIndYoY;
const argv = process.argv.slice(2), gz = argv.filter((a) => a.endsWith('.gz'));
const outJson = argv.includes('--json') ? argv[argv.indexOf('--json') + 1] : null;
const load = (f) => { const j = JSON.parse(zlib.gunzipSync(fs.readFileSync(f))); return j.bars || j; };
const A = load(gz[0] || path.join(R, 'aws/ops/reports/8011-pattern-bars.json.gz')), Bx = gz[1] ? load(gz[1]) : {};
const DAY = 86400, SPLIT = Date.UTC(2011, 0, 1) / 1000, H = 91 * DAY;
const ser = (b) => { const o = []; for (let i = 0; i < b.t.length; i++) if (b.c[i] > 0) o.push({ time: b.t[i] * DAY, close: b.c[i] }); return o; };
const spy = ser(A.SPY);
const syms = Object.keys(A).filter((s) => !/^(SPY|\^GSPC)$/.test(s));
const data = syms.map((s) => ({ s, px: ser(s === 'BTC-USD' && Bx['BTC-USD'] ? Bx['BTC-USD'] : A[s]) }));
if (Bx['ETH-USD']) data.push({ s: 'ETH-USD', px: ser(Bx['ETH-USD']) });
function rsLine(px) { const m = new Map(spy.map((b) => [b.time, b.close])), o = []; let a0 = null, s0 = null;
  for (const b of px) { const v = m.get(b.time); if (!v) continue; if (a0 == null) { a0 = b.close; s0 = v; } o.push({ time: b.time, value: 100 * (b.close / a0) / (v / s0) }); } return o; }
for (const d of data) {
  d.rs = rsLine(d.px);
  const T = d.rs.map((x) => x.time), V = d.rs.map((x) => Math.log(x.value)), C = new Map(d.px.map((b) => [b.time, b.close]));
  d.fwd = new Map(); let j = 0;
  for (let i = 0; i < T.length; i++) { while (j < T.length - 1 && T[j + 1] <= T[i] + H) j++; if (T[j] < T[i] + H - 7 * DAY) continue;
    let lo = Infinity; for (let k = i + 1; k <= j; k++) lo = Math.min(lo, C.get(T[k])); d.fwd.set(T[i], { dr: V[j] - V[i], fall10: lo <= C.get(T[i]) * 0.9 }); }
}
function run(p) {
  const acc = { tr: { n: 0, f: 0, sum: 0, lag: 0, fall: 0, bn: 0, bsum: 0, blag: 0, bfall: 0, eps: 0 }, te: { n: 0, f: 0, sum: 0, lag: 0, fall: 0, bn: 0, bsum: 0, blag: 0, bfall: 0, eps: 0 } };
  for (const d of data) {
    const dv = Y.divergence(d.rs, d.px, p); let prev = false;
    for (const x of dv) { if (x.s == null) { prev = false; continue; } const f = d.fwd.get(x.time); if (!f) continue; const a = x.time < SPLIT ? acc.tr : acc.te;
      a.bn++; a.bsum += f.dr; if (f.dr < 0) a.blag++; if (f.fall10) a.bfall++;
      if (x.on) { a.n++; a.sum += f.dr; if (f.dr < 0) a.lag++; if (f.fall10) a.fall++; if (!prev) a.eps++; }
      prev = x.on; }
  }
  const sum = (a) => ({ share: a.n / a.bn, episodes: a.eps, fwdRs: a.sum / a.n, baseFwdRs: a.bsum / a.bn, lag: a.lag / a.n, baseLag: a.blag / a.bn, fall10: a.fall / a.n, baseFall10: a.bfall / a.bn, days: a.n });
  return { tr: sum(acc.tr), te: sum(acc.te) };
}
const rows = [];
for (const N of [30, 60, 90, 120]) for (const k of [0.25, 0.4, 0.5, 0.75, 1, 1.25, 1.5]) for (const off of [1, 0.5, 0]) { const p = { N, k, off }; const r = run(p); rows.push({ p, ...r }); }
const ok = rows.filter((r) => r.tr.share >= 0.02 && r.tr.share <= 0.15 && r.tr.days > 200);
ok.sort((a, b) => (b.tr.lag - b.tr.baseLag) - (a.tr.lag - a.tr.baseLag));
const pct = (x) => (x * 100).toFixed(1) + '%';
console.log('symbols', data.length, 'grid', rows.length);
for (const r of ok.slice(0, 8)) console.log(JSON.stringify(r.p), '| 1996-2010 shaded', pct(r.tr.share), 'lag next 3m', pct(r.tr.lag), 'vs', pct(r.tr.baseLag), 'fwd RS', pct(r.tr.fwdRs), 'vs', pct(r.tr.baseFwdRs), 'fall10', pct(r.tr.fall10), 'vs', pct(r.tr.baseFall10),
  '|| 2011-2026 shaded', pct(r.te.share), 'lag', pct(r.te.lag), 'vs', pct(r.te.baseLag), 'fwd RS', pct(r.te.fwdRs), 'vs', pct(r.te.baseFwdRs), 'fall10', pct(r.te.fall10), 'vs', pct(r.te.baseFall10), 'episodes/sym-yr', (r.tr.episodes / data.length / 15).toFixed(2), (r.te.episodes / data.length / 16).toFixed(2));
const best = ok[0];
if (outJson) fs.writeFileSync(outJson, JSON.stringify({ made: new Date().toISOString(), symbols: data.map((d) => d.s), horizon_days: 91, best: best.p, train: best.tr, test: best.te, grid: rows }, null, 1));
