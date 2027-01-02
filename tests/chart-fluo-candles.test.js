'use strict';
// Khalid, 2026-12-16 03:12 UTC (photo of chart-pro): "Make the main chart candles in Florencent red and florescent green and look how
// great the wicks look on it"
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const LAYER = require('./fixtures/chart-fluo-candles/pairs.json');
const TURNS = require('./fixtures/chart-turns/pairs.json');
const PAT = require('./fixtures/chart-patterns-v3/pairs.json');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');

test('the main chart draws chart-pro\'s fluorescent bodies, borders and wicks on the dark theme', () => {
  const ENGINE = read('jh-chart-engine.js');
  assert.ok(ENGINE.includes('return dark?{up:"#39ff14",dn:"#ff1744",bu:"#39ff14",bd:"#ff1744",wu:"#39ff14",wd:"#ff1744"}'));
  const PRO = read('jh-chart-pro-look.js');
  assert.ok(PRO.includes('UP = "#39ff14", DN = "#ff1744"'), 'same colours as chart-pro');
  assert.ok(/SKIP_NAMES = \{[^}]*"jh-chart-engine\.js"/.test(read('scripts/reskin_site.py')), 'deploy reskin leaves the engine colours alone');
  assert.ok(read('chart.html').includes('&pat=20261215c&flc=20261216&'));
});

test('the ledger takes this layer off onto chart patterns', () => {
  for (const f of ['jh-chart-engine.js', 'chart.html']) {
    const raw = ledger.peelTurns(read(f), f); /* the Top / Bottom / Reversal layer sits on this one */
    assert.equal(TURNS[f].before, LAYER[f].after, f + ' turns layer sits on this one');
    assert.equal(sha(raw), LAYER[f].after, f);
    assert.equal(sha(ledger.peelFluoCandles(read(f), f)), LAYER[f].before, f);
    assert.equal(LAYER[f].before, PAT[f].after, f + ' sits on chart patterns');
  }
});
