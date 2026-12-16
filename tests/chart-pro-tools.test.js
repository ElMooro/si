'use strict';
// 2026-12-16, Khalid: "Add whatever charting tools you deem important and vastly used in bloomberg and top charting platforms to my chart".
// Fixed range volume profile, regression trend, expected range (volatility cone) and analyst price target on chart.html.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const P = require('../jh-chart-protools.js');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const LAYER = require('./fixtures/chart-pro-tools/pairs.json');
const MENU = require('./fixtures/chart-turns-menu/pairs.json');

function walk(n, vol) {
  let s = 7, p = 100, t = 1500000000; const out = [];
  const r = () => { s = (s * 16807) % 2147483647; return s / 2147483647; };
  for (let i = 0; i < n; i++) {
    const g = Math.sqrt(-2 * Math.log(r())) * Math.cos(2 * Math.PI * r()); const o = p; p = p * Math.exp(vol * g);
    out.push({ time: t += 86400, open: o, high: Math.max(o, p) * 1.002, low: Math.min(o, p) * 0.998, close: p, volume: 1e6 });
  }
  return out;
}

test('volume profile: volume lands at the prices where it traded, POC and a 70% value area', () => {
  const bars = [];
  let t = 1600000000;
  for (let i = 0; i < 40; i++) bars.push({ time: t += 86400, open: 100, high: 101, low: 99, close: 100.5, volume: 1000 });
  for (let i = 0; i < 10; i++) bars.push({ time: t += 86400, open: 110, high: 111, low: 109, close: 109.5, volume: 100 });
  const vp = P.volProfile(bars, bars[0].time, bars[bars.length - 1].time, 24);
  assert.ok(vp.poc > 99 && vp.poc < 101, 'point of control where most volume traded');
  assert.ok(vp.vaPct >= 70 && vp.val >= 98.9 && vp.vah <= 101.5, 'value area holds the heavy rows');
  const sum = vp.bins.reduce((a, b) => a + b.vol, 0);
  assert.ok(Math.abs(sum - 41000) < 1e-6, 'every share is counted once');
  assert.equal(P.volProfile(bars.map((b) => ({ ...b, volume: null })), bars[0].time, bars[49].time), null, 'no volume, no profile');
});

test('regression trend fits a straight line exactly and reports its slope', () => {
  const bars = []; let t = 1600000000;
  for (let i = 0; i < 30; i++) bars.push({ time: t += 86400, close: 50 + 2 * i });
  const g = P.regTrend(bars, bars[29].time, bars[0].time);
  assert.ok(Math.abs(g.lines[0].p0 - 50) < 1e-9 && Math.abs(g.lines[0].p1 - 108) < 1e-9);
  assert.ok(Math.abs(g.r - 1) < 1e-9 && g.sd < 1e-6 && g.bars === 30);
});

test('expected range: the cone widens with the square root of time and its record is measured, not assumed', () => {
  const bars = walk(3000, 0.01);
  const c = P.cone(bars, '1d');
  assert.ok(Math.abs(c.annualVolPct - 15.9) < 2, 'about 1% a day is about 16% a year');
  const m1 = c.marks[0], m3 = c.marks[1];
  assert.equal(m1.label, '1 month'); assert.equal(m3.label, '3 months');
  assert.ok(Math.abs(m3.movePct1 / m1.movePct1 - Math.sqrt(3)) < 0.1);
  assert.ok(m1.inside1.pct > 55 && m1.inside1.pct < 80 && m1.inside2.pct > 88, 'random walk stays inside about 68% / 95%');
  assert.equal(P.cone(bars, '5m'), null, 'intraday bars get no cone');
  assert.equal(P.cone(bars.slice(0, 20), '1d'), null, 'too few bars, no cone');
});

test('analyst target reads data/analyst-consensus.json and never makes one up', () => {
  const doc = { generated_at: '2026-12-15T11:45:34Z', all_tickers: { AAPL: { target_median: 354.29, rec_consensus: 'Buy', components: { total_analysts: 112 } }, 'BRK-B': { target_mean: 500 } } };
  const t = P.target(doc, 'NASDAQ:AAPL', 332.67);
  assert.ok(Math.abs(t.upsidePct - 6.5) < 0.01 && t.analysts === 112 && t.asOf === '2026-12-15');
  assert.equal(P.target(doc, 'BRK.B', 400).target, 500);
  assert.equal(P.target(doc, 'ZZZZ', 10), null);
});

test('the engine draws the four tools and lists them; chart.html asks for the new engine', () => {
  const e = read('jh-chart-engine.js');
  assert.ok(e.includes('["regtrend","R","Regression trend"]') && e.includes('["frvp","VP","Fixed range volume profile"]'));
  assert.ok(e.includes('{id:"xrng"') && e.includes('{id:"anrt"') && e.includes('function paintProTools('));
  assert.ok(e.includes('row("xrng","Expected range (volatility cone)")') && e.includes('/data/analyst-consensus.json'));
  assert.ok(read('chart.html').includes('&ptl=20261216c&'));
  assert.ok(e.includes('range tool clicked past the last bar'), 'a range tool clicked past the last bar ends there');
  assert.ok(e.includes('function proSnapPts(') && e.includes('clip-path="url(#jhProClip)"') && e.includes('ts.scrollToPosition(want,false)'), 'clicks past the last bar snap to it; the cone gets room and stays off the price axis');
});

test('the pro tools layer sits on the short Top / Bottom / Reversal menus and comes off cleanly', () => {
  for (const f of ['jh-chart-engine.js', 'chart.html']) {
    const raw = ledger.peelTfFavs(ledger.peelProTools2(read(f), f), f); /* the favourite time frames layer (2026-12-16) sits on this one */
    assert.equal(sha(raw), LAYER[f].after, f);
    assert.equal(sha(ledger.peelProTools(raw, f)), LAYER[f].before, f);
    assert.equal(LAYER[f].before, MENU[f].after, f + ' sits on the turns menu layer');
  }
});
