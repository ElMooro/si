#!/usr/bin/env node
/* Tuning study for the year-ago top marks on the RS line vs SPY (jh-chart-indyoy.js TOPS).
   Khalid 2026-12-21: "the change over a year ago and yoy % needs to be tunning against history bcs they are supposed to mark bitcoin top".
   Input: aws/ops/reports/8888-yoy-tops-bars.json.gz (bars as the chart reads them, ops 8888). Rules are picked on the Bitcoin cycle tops
   up to 2018 and only checked on the later ones. Usage: node scripts/yoy_tops_study.js [bars.json.gz] [--json out.json] */
'use strict';
const fs = require('fs'), zlib = require('zlib'), vm = require('vm'), path = require('path');
const R = path.join(__dirname, '..');
const box = { window: {} }; box.window.window = box.window;
vm.runInNewContext(fs.readFileSync(path.join(R, 'jh-chart-indyoy.js'), 'utf8'), box.window);
const Y = box.window.JHIndYoY;
const argv = process.argv.slice(2);
const file = argv.find((a) => a.endsWith('.gz')) || path.join(R, 'aws/ops/reports/8888-yoy-tops-bars.json.gz');
const outJson = argv.includes('--json') ? argv[argv.indexOf('--json') + 1] : null;
const raw = JSON.parse(zlib.gunzipSync(fs.readFileSync(file)));
const B = raw.bars || raw;
const DAY = 86400, SPLIT = Date.UTC(2020, 0, 1) / 1000;
const iso = (t) => new Date(t * 1000).toISOString().slice(0, 10);
function series(sym) { const b = B[sym]; const out = []; for (let i = 0; i < b.t.length; i++) if (b.c[i] != null && b.c[i] > 0) out.push({ time: b.t[i] * DAY, close: b.c[i] }); return out; }
function rsLine(px, bench) { /* stock / benchmark on days both have a bar (the chart's jhInst.alignExact), first day = 100 */
  const m = new Map(bench.map((b) => [b.time, b.close])), out = []; let a0 = null, s0 = null;
  for (const b of px) { const s = m.get(b.time); if (!s) continue; if (a0 == null) { a0 = b.close; s0 = s; } out.push({ time: b.time, value: 100 * (b.close / a0) / (s / s0) }); }
  return out;
}
function cycleTops(px, minFall) { /* highest close within a year either side, followed by a fall of minFall before a new high */
  const out = [];
  for (let i = 0; i < px.length; i++) {
    const t = px[i].time, c = px[i].close; let ok = true;
    for (let k = i - 1; k >= 0 && px[k].time >= t - 365 * DAY; k--) if (px[k].close > c) { ok = false; break; }
    if (!ok) continue;
    for (let k = i + 1; k < px.length && px[k].time <= t + 365 * DAY; k++) if (px[k].close > c) { ok = false; break; }
    if (!ok) continue;
    let lo = c; for (let k = i + 1; k < px.length && px[k].close <= c; k++) lo = Math.min(lo, px[k].close);
    if (lo <= c * (1 - minFall) && t >= px[0].time + 365 * DAY) out.push({ time: t, close: c, fall: 1 - lo / c });
  }
  return out;
}
function after(px, t, c) { /* fall before a rise of 20% above the mark's price, within a year */
  let lo = c, i = px.findIndex((b) => b.time > t); if (i < 0) return { fall: 0, rose: false };
  for (; i < px.length && px[i].time <= t + 365 * DAY; i++) { if (px[i].close > c * 1.2) return { fall: 1 - lo / c, rose: true }; lo = Math.min(lo, px[i].close); }
  return { fall: 1 - lo / c, rose: false };
}
function score(marks, tops, px, from, to, win) {
  const tp = tops.filter((x) => x.time >= from && x.time < to), mk = marks.filter((m) => m.time >= from && m.time < to);
  const hits = tp.map((x) => { const m = mk.filter((m) => m.time >= x.time - win[0] * DAY && m.time <= x.time + win[1] * DAY); return m.length ? Math.round((m[0].time - x.time) / DAY) : null; });
  const near = (m) => tp.some((x) => m.time >= x.time - win[0] * DAY && m.time <= x.time + win[1] * DAY);
  const good = mk.map((m) => { const a = after(px, m.time, m.price); return a.fall >= 0.4 && !a.rose; });
  return { tops: tp.length, hits: hits.filter((h) => h != null).length, days: hits, marks: mk.length, falseMarks: mk.filter((m, i) => !near(m) && !good[i]).length,
    goodMarks: good.filter(Boolean).length, list: mk.map((m, i) => ({ date: iso(m.time), price: m.price, good: good[i], near: near(m), kind: m.kind })) };
}
const btc = series('BTC-USD'), spy = series('SPY'), eth = B['ETH-USD'] ? series('ETH-USD') : null;
const tops = cycleTops(btc, 0.5);
console.log('BTC bars', btc.length, iso(btc[0].time), '->', iso(btc[btc.length - 1].time));
console.log('BTC cycle tops (a year either side, then -50%):', tops.map((x) => iso(x.time) + ' ' + x.close.toFixed(0) + ' (-' + Math.round(x.fall * 100) + '%)').join(', '));
const rs = argv.includes('--price') ? btc.map((b) => ({ time: b.time, value: b.close })) : rsLine(btc, spy);
const WIN = [90, 30];
const GRID = [];
for (const L of [30, 60, 90]) for (const q of [0.85, 0.9, 0.95, 0.98, 1]) for (const W of [545, 730, 1095, 1460]) for (const f of [0.1, 0.15, 0.25, 0.35]) for (const zA of [0.15, 0.3])
  for (const d of [null, 0.5, 0.6, 0.7, 0.8]) for (const zB of [0.03, 0.06, 0.1]) for (const cool of [180, 300]) { if (d == null && zB !== 0.03) continue; GRID.push({ L, q, W, f, zA, d, zB, cool }); }
const res = {};
for (const mode of ['pct', 'chg']) {
  const line = Y.yoy(rs, mode).pts.filter((p) => p.value != null);
  const pre = Y.prep(line, btc, mode === 'pct');
  const rows = GRID.map((p0) => {
    const p = Object.assign({ pct: mode === 'pct' }, p0);
    const marks = Y.tops(line, btc, p, pre);
    const tr = score(marks, tops, btc, 0, SPLIT, WIN), te = score(marks, tops, btc, SPLIT, 1e12, WIN);
    const dist = tr.days.filter((d) => d != null).reduce((a, d) => a + Math.abs(d), 0) / Math.max(1, tr.hits);
    return { p, tr, te, key: [tr.hits, -tr.falseMarks, -dist] };
  });
  rows.sort((a, b) => (b.key[0] - a.key[0]) || (b.key[1] - a.key[1]) || (b.key[2] - a.key[2]));
  if (argv.includes('--div')) { const dv = rows.filter((r) => r.p.d != null); console.log('\n-- %s with the divergence part, best 8 on the early tops:', mode); dv.slice(0, 8).forEach((r) => console.log(JSON.stringify(r.p), 'train', r.tr.hits + '/' + r.tr.tops, 'false', r.tr.falseMarks, '| check', r.te.hits + '/' + r.te.tops, 'false', r.te.falseMarks, r.te.list.map((m) => m.date + (m.near ? '*' : m.good ? '+' : '')).join(' '))); }
  const best = argv.includes('--div') ? rows.filter((r) => r.p.d != null)[0] : rows[0];
  res[mode] = { best: best.p, train: best.tr, test: best.te, top5: rows.slice(0, 5).map((r) => ({ p: r.p, tr: [r.tr.hits, r.tr.tops, r.tr.falseMarks], te: [r.te.hits, r.te.tops, r.te.falseMarks] })) };
  if (eth) { const er = rsLine(eth, spy), el = Y.yoy(er, mode).pts.filter((p) => p.value != null), et = cycleTops(eth, 0.5); res[mode].eth = score(Y.tops(el, eth, best.p), et, eth, 0, 1e12, WIN); res[mode].ethTops = et.map((x) => iso(x.time)); }
  console.log('\n=== %s ===', mode === 'pct' ? '%YoY' : 'ΔYoY', JSON.stringify(best.p));
  console.log('train (tops before 2020):', JSON.stringify({ hits: best.tr.hits + '/' + best.tr.tops, days: best.tr.days, falseMarks: best.tr.falseMarks, marks: best.tr.list }));
  console.log('check (2020 on):', JSON.stringify({ hits: best.te.hits + '/' + best.te.tops, days: best.te.days, falseMarks: best.te.falseMarks, marks: best.te.list }));
  if (res[mode].eth) console.log('ETH (not tuned on):', JSON.stringify({ tops: res[mode].ethTops, hits: res[mode].eth.hits + '/' + res[mode].eth.tops, days: res[mode].eth.days, falseMarks: res[mode].eth.falseMarks }));
  console.log('next best:', JSON.stringify(res[mode].top5.slice(1)));
}
if (outJson) fs.writeFileSync(outJson, JSON.stringify({ made: new Date().toISOString(), bars: path.basename(file), btcTops: tops.map((x) => iso(x.time)), win: WIN, res }, null, 1));
