#!/usr/bin/env node
/* turns - which indicators of the S&P 500 drop box are turning now, and how well the three signs of a turn did since 1996 (Khalid, 2027-01-01:
   "there has to be a better way to see early trend reversal on these indicators"). It runs the chart's own two files, so the list and the
   windows always say the same. node turns.js <documents.json> <out.json> [day]; build.py hands it the documents the chart would read. */
'use strict';
const fs = require('fs'), path = require('path');
const ROOT = path.join(__dirname, '..', '..');
const S = require(path.join(ROOT, 'jh-chart-spx.js')), T = require(path.join(ROOT, 'jh-chart-indturn.js'));
const sig = (x) => (Number.isFinite(x) ? +x.toPrecision(5) : null);
const mid = (a) => a.slice().sort((x, y) => x - y)[a.length >> 1];
const pc = (a, b) => (b ? Math.round((100 * a) / b) : null);
const week = (s) => T.weekOf(Date.parse(s) / 1000);

/* the real turns are read afterwards, from the whole line: swings of two and a half usual moves of its whole history */
function pooled(all, a, b) {
  const z = { n: 0, hit: 0, lag: [], miss: 0, turns: 0, e: [0, 0, [], 0], u: [0, 0, [], 0], o: [0, 0, [], 0] };
  for (const r of all) {
    const y = r.y, f = r.from, c = [];
    for (let i = 13; i < y.length; i++) { const d = Math.abs(y[i] - y[i - 13]); if (Number.isFinite(d)) c.push(d); }
    const m = c.length ? mid(c) : 0; if (!(m > 0)) continue;
    const H = T.legs(y, y.map(() => m), 2.5).flips, within = (w) => f + w >= a && f + w < b;
    const leg = (w) => { for (let j = 0; j < H.length - 1; j++) if (H[j].e < w && w <= H[j + 1].e) return H[j].d; return 0; };
    const zero = []; let p = 0;
    y.forEach((v, i) => { const s = Math.sign(v) || 0; if (s && p && s !== p) zero.push({ w: i, d: s }); if (s) p = s; });
    for (const l of r.likely) { const q = y[l.w], x = y[l.w + 13]; if (within(l.w) && Number.isFinite(q) && Number.isFinite(x)) { z.n++; if ((x - q) * l.d > 0) z.hit++; } }
    for (const [k, list] of [['e', r.flips], ['u', r.turns], ['o', zero]]) for (const l of list) { const d = within(l.w) ? leg(l.w) : 0; if (d) { z[k][0]++; if (d !== l.d) z[k][1]++; } }
    for (let j = 1; j < H.length - 1; j++) {
      const { e, d } = H[j], nx = H[j + 1].e; if (!within(e)) continue;
      z.turns++;
      const l = r.likely.filter((q) => q.d === d && q.w > H[j - 1].e && q.w < nx).map((q) => q.w - e).sort((p1, q1) => Math.abs(p1) - Math.abs(q1))[0];
      if (l === undefined) z.miss++; z.lag.push(l === undefined ? 999 : l);
      for (const [k, list] of [['e', r.flips], ['u', r.turns], ['o', zero]]) { const q = list.find((x) => x.d === d && x.w > e && x.w <= nx); if (!q) z[k][3]++; z[k][2].push(q ? q.w - e : 999); }
    }
  }
  const part = (k, n) => ({ [n + '_lag']: mid(z[k][2]), [n + '_caught']: 100 - pc(z[k][3], z.turns), [n + '_false']: pc(z[k][1], z[k][0]) });
  return z.turns ? { turns: z.turns, calls: z.n, likely: pc(z.hit, z.n), likely_lag: mid(z.lag), likely_caught: 100 - pc(z.miss, z.turns), ...part('e', 'early'), ...part('u', 'sure'), ...part('o', 'zero') } : null;
}

function build(docs, day) {
  S._set(docs);
  const ids = [...new Set(S.groups.flatMap((g) => g[1]))].filter((id) => (S.def(id).need || []).length), end = Date.parse(day) / 1000, rows = {}, all = [], missing = [];
  for (const id of ids) {
    let o = null; try { o = S.data(id); } catch (e) { o = null; }
    const r = o && o.t.length > 100 / 4 ? T.calc(o.t, o.v, 'pct', end) : null;
    if (!r) { missing.push(id); continue; }
    all.push(r);
    const z = r.now, c = r.record;
    rows[id] = { k: z.k, d: z.d, w: z.since === null ? null : r.from + z.since, y: sig(z.y), f: sig(z.f), p: r.pct ? 1 : 0, c: [c.turns, c.likely[0], c.likely[1], c.lag.likely, c.early[0], c.early[1], c.lag.early, c.lag.zero, c.missed.zero] };
  }
  return { engine: 'spx-direction', version: '1.0.0', as_of: day.slice(0, 10), week: T.weekOf(end - 86400), rows, missing, pooled: { before: pooled(all, week('1996-01-01'), week('2011-01-01')), since: pooled(all, week('2011-01-01'), 1e9) } };
}
module.exports = { build, pooled };
if (require.main === module) {
  const [from, to, day] = process.argv.slice(2), d = build(JSON.parse(fs.readFileSync(from, 'utf8')), day || new Date().toISOString());
  fs.writeFileSync(to, JSON.stringify(d));
  const n = Object.values(d.rows).filter((r) => r.k !== 'none' && d.week - r.w <= 4);
  console.log(Object.keys(d.rows).length, 'indicators,', n.length, 'turning in the last four weeks; missing', d.missing.join(' ') || 'none');
  console.log('since 2011', JSON.stringify(d.pooled.since)); console.log('before', JSON.stringify(d.pooled.before));
}
