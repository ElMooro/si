'use strict';
// Khalid, 2026-12-11: "You should also add the functions percent change, yearly percent change to every chart on my system."
// chart.html already has the change views (YoY, % Chg, change from a year ago and more) for the main series. In those views the compare
// symbols used to drop off the chart; now each one is changed against its own base, the same way as the main series. The absolute-change
// views (Change, Chg from yr ago) leave them out. The byte ledger (tests/fixtures/chart-compare-change/pairs.json) takes this layer off first.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');

const R = path.join(__dirname, '..');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
// Read through the newer layer (2026-12-12 Industries button).
const ENGINE = require('./helpers/chart-macro-line-preservation.cjs').peelIndustryCycle(fs.readFileSync(path.join(R, 'jh-chart-engine.js'), 'utf8'), 'jh-chart-engine.js');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const LAYER = require('./fixtures/chart-compare-change/pairs.json');
const K = require('./fixtures/chart-korea/pairs.json');

test('in a change view the compare symbols are drawn, each changed against its own base', () => {
  const i = ENGINE.indexOf('paintChangeExtras(d, h, volShow, pct);'), block = ENGINE.slice(i, i + 2200);
  assert.ok(i > 0);
  assert.ok(block.includes('if(mode!=="chg"&&mode!=="yoyd"){'), 'absolute-change views leave compares out');
  assert.ok(block.includes('for(var cj=0;cj<compare.length;cj++){'));
  assert.ok(block.includes('computeChange(cbx, mode)'), 'the same change as the main series');
  assert.ok(block.includes('await vsSpy(cbx,current)'), 'vs SPX for each compare too');
  assert.ok(block.includes('if(!current())return;'), 'a newer paint wins');
});

test('the ledger takes this layer off first: what stood before is the chart as the Korea chips button left it, byte for byte', () => {
  const f = 'jh-chart-engine.js';
  assert.equal(sha(ENGINE), LAYER[f].after);
  const before = ledger.peelCompareChange(ENGINE, f);
  assert.equal(sha(before), LAYER[f].before);
  assert.ok(!before.includes('for(var cj=0;cj<compare.length;cj++){'));
  assert.equal(ledger.peelCompareChange(before, f), before);
  assert.equal(LAYER[f].before, K[f].after, 'sits on the Korea layer');
});
