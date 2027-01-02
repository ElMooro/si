'use strict';
// 2026-12-15, Khalid: "i dont want a million chart pattern a want the very clear 100% ones : nicolas darvas breakout box, wyckoff accumulation, wyckoff distribution, wyckoff spring, wyckoff upthrust, double tops, double bottoms, head and shoulder, inverse head and shoulders, price ceiling ..., price floor ... But i want you to do deep research bcs i.want it to be perfect".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const P = require('../jh-chart-patterns.js');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const LAYER = require('./fixtures/chart-patterns-v3/pairs.json');
const SIG = require('./fixtures/chart-signal-layers/pairs.json');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');

// Bars from a list of [close] turning points, joined by straight lines with small wiggles.
function path2bars(points, start) {
  const out = []; let t = start || 1600000000; let k = 0;
  for (let s = 1; s < points.length; s++) {
    const [n0, p0] = points[s - 1], [n1, p1] = points[s];
    for (let i = n0; i < n1; i++) {
      const c = p0 + (p1 - p0) * (i - n0) / (n1 - n0) + ((k++ % 2) ? 0.15 : -0.15);
      out.push({ time: t, open: c, high: c + 0.4, low: c - 0.4, close: c, volume: 1e6 });
      t += 86400;
    }
  }
  return out;
}

test('a textbook double top is found, confirmed on the neckline break, with the measured target', () => {
  // run up 60 -> 100, drop to 88, back to 100, then break down to 75
  const d = path2bars([[0, 60], [60, 100], [80, 88], [100, 100], [130, 75], [160, 74]]);
  const res = P.find(d);
  const dt = res.dt.filter((r) => r.state !== 'forming');
  assert.ok(dt.length >= 1, 'double top found');
  const r = dt[dt.length - 1];
  assert.ok(Math.abs(r.pT - 88) < 1.5, 'neckline at the valley');
  assert.ok(r.conf > 100 && d[r.conf].close < r.pT, 'confirmed on a close below the neckline, after the second peak');
  assert.ok(Math.abs(r.tgt - (r.pT - r.H)) < 0.01 && r.H > 10, 'target = neckline minus height');
});

test('the mirror image gives a double bottom', () => {
  const d = path2bars([[0, 140], [60, 100], [80, 112], [100, 100], [130, 125], [160, 126]]);
  assert.ok(P.find(d).db.filter((r) => r.state !== 'forming').length >= 1);
});

test('a head and shoulders top is found', () => {
  const d = path2bars([[0, 60], [50, 95], [65, 85], [85, 105], [100, 85], [118, 95], [135, 84], [165, 66], [190, 65]]);
  assert.ok(P.find(d).hs.length >= 1);
});

test('a price ceiling hit three times is found', () => {
  const d = path2bars([[0, 70], [30, 100], [45, 90], [60, 100], [75, 91], [90, 100], [105, 92], [130, 93]]);
  assert.ok(P.find(d).ceiling.length >= 1);
});

test('only the listed kinds are drawn, and nothing is marked before the bar that confirms it', () => {
  const d = path2bars([[0, 60], [60, 100], [80, 88], [100, 100], [130, 75], [160, 74]]);
  const pack = P.detect(d, { tf: 'D' });
  assert.equal(pack.version, '3.1.0');
  assert.deepEqual(Object.keys(P.NAMES).sort(), ['ceiling', 'darvas', 'db', 'dt', 'floor', 'hs', 'ihs', 'spring', 'upthrust', 'wacc', 'wdist'].sort());
  const dt = P.find(d).dt.find((r) => r.state !== 'forming');
  const mk = pack.markers.find((m) => m.text === 'DT');
  assert.ok(mk && mk.time === d[dt.conf].time, 'DT mark sits on the confirming bar');
  assert.ok(pack.shapes.some((s) => s.kind === 'poly' && s.pts.length >= 4));
  for (const s of pack.shapes) for (const q of s.pts || []) assert.ok(Number.isFinite(q.t) && Number.isFinite(q.p));
});

test('stats come from the 85-symbol back test since 1996', () => {
  assert.equal(P.STATS.dt.target, 45);
  assert.equal(P.STATS.db.target, 65);
  // every pattern has a measured-move track record (2026-12-15 23:13 UTC ask: price target and how far it should travel)
  for (const k of Object.keys(P.NAMES)) assert.ok(P.STATS[k].target > 0 && P.STATS[k].days > 0, k);
});

// 2026-12-15 23:13 UTC, Khalid: "it should also show price resulting from such a rule like.how far is the price supposed to travel and whats the price target"
test('every live pattern carries its price target and how far price should travel', () => {
  const d = path2bars([[0, 60], [60, 100], [80, 88], [100, 100], [130, 80]]);
  const live = P.summary(d);
  const dt = live.find((x) => x.kind === 'dt');
  assert.ok(dt, JSON.stringify(live));
  assert.ok(Math.abs(dt.target - (dt.from - dt.move)) < 0.01 && dt.dir === 'down' && dt.movePct < 0);
  assert.ok(/target \d/.test(dt.text) && /%/.test(dt.text), dt.text);
  assert.equal(dt.reachPct, P.STATS.dt.target);
  // a ceiling that is still holding gives the target if it breaks
  const c = P.summary(path2bars([[0, 70], [30, 100], [45, 90], [60, 100], [75, 91], [90, 100], [105, 92], [130, 93]])).find((x) => x.kind === 'ceiling');
  assert.ok(c && c.ifBreak === 1 && c.target > 100 && /if it breaks above/.test(c.text), JSON.stringify(c));
});

test('target lines on the chart name the price, the move and how often it was reached', () => {
  const d = path2bars([[0, 60], [60, 100], [80, 88], [100, 100], [130, 75], [160, 74]]);
  const lab = P.detect(d).lines.filter((l) => l.kind === 'tgt').map((l) => l.lab).join(' | ');
  assert.match(lab, /DT target \d+\.\d\d \(\u2212\d+(\.\d)?%\) \u00b7 45% reach it/);
  assert.equal(P.fmtPx(104230.4), '104,230');
  assert.equal(P.fmtPct(-8.14), '\u22128.1%');
});

test('the engine draws pattern outlines and chart.html asks for v5; the ledger takes this layer off onto the signal layers', () => {
  const ENGINE = read('jh-chart-engine.js'), HTML = read('chart.html');
  assert.ok(ENGINE.includes('if(z.kind==="poly"){'));
  assert.ok(ENGINE.includes('Patterns now: one line per live pattern with its price target'));
  assert.ok(HTML.includes('<script src="/jh-chart-patterns.js?v=5"></script>'));
  assert.ok(HTML.includes('&sig=20261215&pat=20261215c&'));
  for (const [f, raw] of [['jh-chart-engine.js', ENGINE], ['chart.html', HTML]]) {
    assert.equal(sha(ledger.peelFluoCandles(raw, f)), LAYER[f].after, f + ' under the fluorescent candles layer');
    assert.equal(sha(ledger.peelChartPatterns(raw, f)), LAYER[f].before, f);
    assert.equal(LAYER[f].before, SIG[f].after, f + ' sits on the signal layers');
  }
});

test('the desktop app reads stocks with the same pattern rules (byte copy)', () => {
  assert.equal(read('desktop/src/shared/chart-patterns.js'), read('jh-chart-patterns.js'));
  assert.ok(read('desktop/src/shared/technicals.js').includes("require('./chart-patterns.js')"));
});
