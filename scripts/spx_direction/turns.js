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

/* against the tops and bottoms seen afterwards (jh-chart-indturn.js grade), all indicators together */
function pooled(all, a, b) {
  const z = { turns: 0, likely: [0, 0], L: [], early: [0, 0, []], sure: [0, 0, []], zero: [0, 0, []] };
  for (const r of all) {
    const g = T.grade(r, a, b); z.turns += g.turns; z.likely[0] += g.likely[0]; z.likely[1] += g.likely[1]; z.L.push(...g.L);
    for (const k of ['early', 'sure', 'zero']) { z[k][0] += g[k].n; z[k][1] += g[k].bad; z[k][2].push(...g[k].lag); }
  }
  const got = (l) => pc(l.filter((q) => q < 999).length, l.length), part = (k) => ({ [k + '_lag']: mid(z[k][2]), [k + '_caught']: got(z[k][2]), [k + '_false']: pc(z[k][1], z[k][0]) });
  return z.turns ? { turns: z.turns, calls: z.likely[0], likely: pc(z.likely[1], z.likely[0]), likely_lag: mid(z.L.filter((q) => q < 999)), likely_caught: got(z.L), ...part('early'), ...part('sure'), ...part('zero') } : null;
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
    rows[id] = { k: z.k, d: z.d, w: z.since === null ? null : r.from + z.since, y: sig(z.y), f: sig(z.f), p: r.pct ? 1 : 0, c: [c.turns, ...c.likely, c.early.n, c.early.bad, c.early.lag, c.sure.n, c.sure.bad, c.sure.lag, c.zero.lag, c.zero.missed] };
  }
  return { engine: 'spx-direction', version: '1.1.0', as_of: day.slice(0, 10), week: T.weekOf(end - 86400), rows, missing, pooled: { before: pooled(all, week('1996-01-01'), week('2011-01-01')), since: pooled(all, week('2011-01-01'), 1e9) } };
}
module.exports = { build, pooled };
if (require.main === module) {
  const [from, to, day] = process.argv.slice(2), d = build(JSON.parse(fs.readFileSync(from, 'utf8')), day || new Date().toISOString());
  fs.writeFileSync(to, JSON.stringify(d));
  const n = Object.values(d.rows).filter((r) => r.k !== 'none' && d.week - r.w <= 4);
  console.log(Object.keys(d.rows).length, 'indicators,', n.length, 'turning in the last four weeks; missing', d.missing.join(' ') || 'none');
  console.log('since 2011', JSON.stringify(d.pooled.since)); console.log('before', JSON.stringify(d.pooled.before));
}
