'use strict';
/* Khalid, 2026-12-16: "Remove that blue line at the bottom of the screen i dont know whats that".
   It was the navigator strip (#mini): a small whole-history chart with a blue area line under the time axis. */
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const LAYER = require('./fixtures/chart-no-navigator/pairs.json');
const BELOW = require('./fixtures/chart-coin-intraday/pairs.json');

test('the navigator never turns on and has no Settings row', () => {
  const e = read('jh-chart-engine.js');
  assert.ok(!e.includes('if(lay.miniOn!=null) miniOn=lay.miniOn;'), 'a saved layout cannot turn it on');
  assert.ok(!e.includes('<span>Navigator</span>'), 'no Settings row');
  assert.ok(e.includes('miniOn=false; /* 2026-12-16 the navigator strip is gone'));
  assert.ok(/var dark=true, liveOn=true, liveT=null, dwinOn=false, miniOn=false/.test(e), 'off by default');
  assert.ok(read('chart.html').includes('&nonav=20261216&'), 'chart.html fetches the new engine');
});

test('the layer is ledgered on top of coin intraday and comes off cleanly', () => {
  for (const f of ['jh-chart-engine.js', 'chart.html']) {
    const raw = ledger.peelSmoothLive(read(f), f); /* the smooth live layer (Dec 16) sits on top */
    assert.equal(sha(raw), LAYER[f].after, f);
    assert.equal(sha(ledger.peelNoNavigator(raw, f)), LAYER[f].before, f);
    assert.equal(LAYER[f].before, BELOW[f].after, f + ' sits on coin intraday');
  }
});
