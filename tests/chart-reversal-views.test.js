'use strict';
// Khalid, 2026-12-13: "Under change add all metrics that would help spot early trend reversal. Also you should add smthg that measure
// candle stick heights and volume bcs that would.meadure velocity". The Change menu gains an "Early reversal" group and the Indicators
// list a Velocity pane. Each view is computed from the plotted bars only. The byte ledger takes this layer off first
// (tests/fixtures/chart-reversal-views/pairs.json).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const ENGINE = read('jh-chart-engine.js'), HTML = read('chart.html');
const LAYER = require('./fixtures/chart-reversal-views/pairs.json');

function metrics() {
  const a = ENGINE.indexOf('  function revEma('), b = ENGINE.indexOf('  async function loadSpxDaily(');
  assert.ok(a > 0 && b > a);
  const UP = 'up', DN = 'dn'; // eslint-disable-line no-unused-vars
  return new Function('UP', 'DN', ENGINE.slice(a, b) + '\nreturn {revMetric, velocityRaw, revEma};')(UP, DN);
}
const bars = (n, f) => Array.from({ length: n }, (_, i) => f(i));

test('the Change menu lists the early-reversal views under their own heading', () => {
  assert.ok(ENGINE.includes('["vsspy","vs SPX"],["_rev","Early reversal"],["accel","Momentum accel"],["vel","Velocity"],["updn","Up vs down volume"],["macdh","MACD histogram"],["rsi","RSI 14"],["stretch","Stretch (z-score)"],["vs50","vs 50-bar avg"],["vs200","vs 200-bar avg"]];'));
  assert.ok(ENGINE.includes('if(t[0]==="_rev") return "<div class=lab>"+t[1]+"</div>";'));
  assert.ok(ENGINE.includes('window.jhSetMode=function(m){ if(m==="_rev"||'), 'the heading is not a mode');
  assert.ok(ENGINE.includes('if(typeof REVM!=="undefined"&&REVM[m]) return revMetric(d,m);'));
  assert.ok(ENGINE.includes('if(typeof REVM!=="undefined"&&REVM[mode]) k=REVH[mode]?"columns":"line";'), 'never a moved candle');
});

test('velocity: candle body against the average range times relative volume; bigger bodies on heavier volume read faster', () => {
  const { velocityRaw } = metrics();
  const d = bars(40, (i) => ({ time: i, open: 100, high: 102, low: 99, close: i < 39 ? 101 : 102, volume: i < 39 ? 1000 : 3000 }));
  const v = velocityRaw(d);
  assert.equal(v[18], null, 'needs 20 bars');
  assert.ok(Math.abs(v[30] - 1 / 3) < 1e-9, 'a 1-point body on a 3-point average range at normal volume');
  assert.ok(v[39] > v[30] * 4, 'twice the body on three times the volume');
  const noVol = velocityRaw(d.map((b) => ({ ...b, volume: 0 })));
  assert.ok(Math.abs(noVol[30] - 1 / 3) < 1e-9, 'with no reported volume the candle size still counts');
});

test('each view gives sane numbers on a turning market', () => {
  const { revMetric } = metrics();
  const d = bars(320, (i) => { const c = 100 + 10 * Math.sin(i / 20) + i * 0.05; return { time: i, open: c - 0.3 * Math.cos(i / 7), high: c + 1, low: c - 1, close: c, volume: 1000 + 100 * (i % 7) }; });
  const rsi = revMetric(d, 'rsi').map((q) => q.value);
  assert.ok(rsi.every((v) => v >= 0 && v <= 100));
  const z = revMetric(d, 'stretch').map((q) => q.value);
  assert.ok(Math.max(...z) < 4.5 && Math.min(...z) > -4.5);
  const ud = revMetric(d, 'updn').map((q) => q.value);
  assert.ok(ud.every((v) => v >= -100 && v <= 100));
  assert.equal(revMetric(d, 'vs200').length, 320 - 199);
  const m = revMetric(d, 'macdh');
  assert.ok(m.length > 250 && m.every((q) => typeof q.color === 'string'), 'bright while growing, faded while shrinking');
  // acceleration turns before price does: at the top of a sine wave momentum is already falling
  const acc = revMetric(d, 'accel'), top = 31; // sin peaks near i=31 (pi/2*20)
  assert.ok(acc.find((q) => q.time === top).value < 0);
});

test('Velocity is also an indicator pane under Trend reversal', () => {
  assert.ok(ENGINE.includes('{id:"velo",n:"Velocity (candle size × volume)",on:0,cat:"Reversal",p:20,c:"#ff9800"},'));
  assert.ok(ENGINE.includes('      row("velo","Velocity (candle size × volume)")+'));
  assert.ok(ENGINE.includes('else if(o.id==="velo"){'));
});

test('window.jhSetTool picks a drawing tool by its id (the Khalid menu uses it)', () => {
  assert.ok(ENGINE.includes('window.jhSetTool=function(t){ if(!allTools().some(function(x){ return x[0]===t; })) return false;'));
});

test('chart.html asks for the new engine', () => {
  const tag = HTML.match(/<script src="\/jh-chart-engine\.js\?[^"]+"><\/script>/)[0];
  assert.ok(tag.includes('&fh=20261213&rvw=20261213b&'));
});

test('the ledger takes this layer off first: what stood before is the chart as the full-height layer left it', () => {
  const F = require('./fixtures/chart-full-height/pairs.json');
  for (const [f, raw] of [['jh-chart-engine.js', ENGINE], ['chart.html', HTML]]) {
    const top = ledger.peelDarkTheme(raw, f); /* the dark-theme layer sits on this one */
    assert.equal(sha(top), LAYER[f].after, f);
    const before = ledger.peelReversalViews(top, f);
    assert.equal(sha(before), LAYER[f].before, f);
    assert.ok(!before.includes('REVM') && !before.includes('&rvw='), f);
    assert.equal(LAYER[f].before, F[f].after, f + ' sits on the layer below');
  }
});
