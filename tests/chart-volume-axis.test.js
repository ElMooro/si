'use strict';
// Khalid 2026-12-16: "The vertical axis is still not all.the way to the right". The one price formatter also labels the volume pane,
// so 158,805,886.65 widened the axis; values of a million or more now read 158.81M.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');

test('big values on the price axis are short (volume no longer widens it)', () => {
  const eng = read('jh-chart-engine.js');
  const m = eng.match(/if\(Math\.abs\(p\)>=1e6\)\{ var aBig=Math\.abs\(p\); return ([^;]+); \}/);
  assert.ok(m, 'short big-number branch in rightPriceFormatter');
  const f = new Function('p', 'var aBig=Math.abs(p); return ' + m[1] + ';');
  assert.equal(f(158805886.65), '158.81M');
  assert.equal(f(29846217), '29.85M');
  assert.equal(f(1234567890), '1.23B');
  assert.equal(f(-2.5e12), '-2.50T');
  assert.match(read('chart.html'), /jh-chart-engine\.js\?[^"]*&vax=20261216&/);
});

test('the volume axis layer is ledgered on top and comes off cleanly', () => {
  const ledger = require('./helpers/chart-macro-line-preservation.cjs');
  const L = require('./fixtures/chart-volume-axis/pairs.json');
  for (const f of ['jh-chart-engine.js', 'chart.html']) {
    const raw = ledger.peelTopBand(read(f), f); // the top market band layer (Dec 16) sits on top
    assert.equal(sha(raw), L[f].after, f);
    assert.equal(sha(ledger.peelVolumeAxis(raw, f)), L[f].before, f);
  }
});
