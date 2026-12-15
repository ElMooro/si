'use strict';
// 2026-12-14, Khalid: "Add this to my indicators" (screenshot: the RS line rolls over while price is still near its high).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const vm = require('vm');
const R = path.join(__dirname, '..');
const ENGINE = fs.readFileSync(path.join(R, 'jh-chart-engine.js'), 'utf8');
const HTML = fs.readFileSync(path.join(R, 'chart.html'), 'utf8');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const LAYER = require('./fixtures/chart-rs-rollover/pairs.json');
const XS = require('./fixtures/chart-crosshair-sync/pairs.json');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');

test('chart.html asks for the new engine and the ledger takes this layer off onto the crosshair sync layer', () => {
  assert.ok(HTML.includes('&xs=20261214&rsr=20261214b&'));
  for (const [f, now] of [['jh-chart-engine.js', ENGINE], ['chart.html', HTML]]) {
    const raw = ledger.peelSignalLayers(now, f); // the engine signals layer (2026-12-15) sits on top of this one
    assert.equal(sha(raw), LAYER[f].after, f);
    assert.equal(sha(ledger.peelRsRollover(raw, f)), LAYER[f].before, f);
    assert.equal(LAYER[f].before, XS[f].after, f + ' sits on the crosshair sync layer');
  }
});

function load() {
  const grab = (a, b) => { const i = ENGINE.indexOf(a); const j = ENGINE.indexOf(b, i); assert.ok(i > 0 && j > i, a); return ENGINE.slice(i, j); };
  const code = grab('  function alignSpy(', '  function rsLine(') + grab('  function rsRollover(', '  function betaVs(');
  const box = { window: {} };
  vm.runInNewContext(code + '\nthis.rsRollover=rsRollover;', box);
  return box.rsRollover;
}
function days(n) { const out = []; let t = Date.UTC(2025, 0, 2) / 1000; for (let i = 0; i < n; i++) { out.push(t); t += 86400; } return out; }

test('flags the first bar where price holds near its high while the RS line turns down', () => {
  const rsRollover = load();
  const T = days(140);
  // SPY climbs steadily; the stock leads until bar 100, then only drifts sideways near its high.
  const spy = T.map((t, i) => ({ time: t, close: 100 * (1 + 0.004 * i) }));
  const stk = T.map((t, i) => ({ time: t, close: i <= 100 ? 50 * (1 + 0.008 * i) : 50 * (1 + 0.8) * (1 - 0.0005 * (i - 100)) }));
  const r = rsRollover(stk, spy, 63);
  assert.ok(r.marks.length === 1, JSON.stringify(r.marks));
  const k = T.indexOf(r.marks[0].time);
  assert.ok(k > 100 && k < 115, 'flag lands soon after the RS peak: bar ' + k);
  assert.equal(r.marks[0].shape, 'arrowDown');
  assert.equal(r.now, true);
  assert.ok(r.priceGap > -5 && r.rsGap <= -2);
});

test('no flag while the stock keeps leading, or when price has already fallen away from its high', () => {
  const rsRollover = load();
  const T = days(140);
  const spy = T.map((t, i) => ({ time: t, close: 100 * (1 + 0.004 * i) }));
  const lead = T.map((t, i) => ({ time: t, close: 50 * (1 + 0.008 * i) }));
  assert.equal(rsRollover(lead, spy, 63).marks.length, 0);
  const crash = T.map((t, i) => ({ time: t, close: i <= 100 ? 50 * (1 + 0.008 * i) : 90 * (1 - 0.02 * (i - 100)) }));
  const r = rsRollover(crash, spy, 63);
  for (const m of r.marks) assert.ok(T.indexOf(m.time) < 104, 'only while price was within 5% of its high');
  assert.equal(r.now, false);
});

test('too little history gives no flag and no number', () => {
  const rsRollover = load();
  const T = days(30);
  const spy = T.map((t) => ({ time: t, close: 100 }));
  const r = rsRollover(spy, spy, 63);
  assert.deepEqual(r.marks, []);
  assert.equal(r.priceGap, null);
});

test('the RS pane draws the flag, the value reads ROLLOVER, and the Indicators list shows it under TREND REVERSAL', () => {
  assert.ok(ENGINE.includes('{id:"rsline",n:"RS line vs SPY (rollover)",on:0,cat:"Stats",p:63}'));
  assert.ok(/rsRollover\(d, spyBars, o\.p\|\|63\)[^\n]*rsS\.setMarkers\(rr\.marks\)/.test(ENGINE));
  assert.ok(ENGINE.includes('" · ROLLOVER"'));
  const rev = ENGINE.slice(ENGINE.indexOf('"<div class=lab>TREND REVERSAL</div>"'), ENGINE.indexOf('row("rsidiv","Divergence")'));
  assert.ok(rev.includes('row("rsline","RS line rollover (vs SPY)")'));
  assert.ok(!/Math\.random/.test(ENGINE.slice(ENGINE.indexOf('  function rsRollover('), ENGINE.indexOf('  function betaVs('))));
});
