'use strict';
// Khalid, 2026-12-13: "the charts candle should use the fulle height, wicks, volume behind them. The candles should occupy the whole
// chart. The volume shouldnt occupy fifth of the chart ... i just dont thjnk it ahould completely block part of the chart".
// The price scale no longer keeps the bottom fifth for volume; the volume bars are made before the price series, so they paint behind
// the candles. The byte ledger (tests/fixtures/chart-full-height/pairs.json) takes this layer off first.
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
const LAYER = require('./fixtures/chart-full-height/pairs.json');

test('the price scale keeps no room under the candles for volume', () => {
  assert.ok(!/volShow\?0\.22/i.test(ENGINE) && !ENGINE.includes('lastVolShow?0.22'));
  assert.ok(ENGINE.includes('scaleMargins:{ top:0.06, bottom:0.04 } },'));
  assert.ok(ENGINE.includes('    var bot=0.04;'));
  assert.ok(ENGINE.includes('    var paneBot=0.04;'));
});

test('volume is made before the price series, so the candles paint on top of it', () => {
  const at = ENGINE.indexOf('      var display=displayBars(d), c, pxF=pxFormat(display);');
  const pre = ENGINE.indexOf('volPre=chart.addHistogramSeries(', at);
  const main = ENGINE.indexOf('c=chart.addCandlestickSeries(', at);
  const reuse = ENGINE.indexOf('var v=volPre||chart.addHistogramSeries(', at);
  assert.ok(at > 0 && pre > at && main > pre && reuse > main, [at, pre, main, reuse].join(','));
  assert.ok(ENGINE.includes('if(!volPre) series.push(v);'), 'the early volume series is removed once, with the rest');
  assert.ok(ENGINE.slice(pre - 120, pre).includes('if(volShow)'), 'made only when volume is shown');
});

test('chart.html asks for the new engine', () => {
  const tag = HTML.match(/<script src="\/jh-chart-engine\.js\?[^"]+"><\/script>/)[0];
  assert.ok(tag.includes('&bbg=20261213&fh=20261213&'));
});

test('the ledger takes this layer off first: what stood before is the chart as the Bloomberg studies left it', () => {
  const B = require('./fixtures/chart-bloomberg-studies/pairs.json');
  for (const [f, raw] of [['jh-chart-engine.js', ENGINE], ['chart.html', HTML]]) {
    const top = ledger.peelReversalViews(raw, f); // the early-reversal views layer sits on top of this one
    assert.equal(sha(top), LAYER[f].after, f);
    const before = ledger.peelFullHeight(raw, f);
    assert.equal(sha(before), LAYER[f].before, f);
    assert.ok(!before.includes('volPre') && !before.includes('&fh='), f);
    assert.equal(LAYER[f].before, B[f].after, f + ' sits on the layer below');
  }
});
