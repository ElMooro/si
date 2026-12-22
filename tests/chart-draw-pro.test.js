// Dec 17: main chart drawing tools rebuilt like TradingView (jh-chart-drawpro.js) and Bloomberg's missing studies.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const R = path.resolve(__dirname, '..');
const read = f => fs.readFileSync(path.join(R, f), 'utf8');
const sha = s => crypto.createHash('sha256').update(s).digest('hex');
const DP = require('../jh-chart-drawpro.js');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');

test('chart.html loads the drawing layer after the rail and the engine carries its hooks', () => {
  const html = read('chart.html'), eng = read('jh-chart-engine.js');
  assert.match(html, /<script src="\/jh-chart-railkit\.js\?v=20261217"><\/script>\n<script src="\/jh-chart-drawpro\.js\?v=20261217b?"><\/script>/);
  assert.match(html, /&rk=20261217&dpro=20261217&(?:tq=20261217&)?(?:dund=20261217&)?(?:rgy=20261217&)?(?:six=20261218&)?fit=/);   // Dec 17 tab quotes key follows (tests/chart-tab-live.test.js)
  assert.match(eng, /window\.jhDrawPaint\(d,\{w:w,h:h,sel:selDraw===d\.id\}\)/);
  assert.match(eng, /if\(hk!=null\)\{ parts\.push\(hk\); continue; \}/);
  assert.match(eng, /window\.jhDrawOverlay\(w,h\)/);
  assert.match(eng, /hh=window\.jhDrawHit\(x,y\)/);
  assert.match(eng, /window\.jhDrawCore=\{/);
});

test('the ledger takes this layer off first', () => {
  const L = require('./fixtures/chart-draw-pro/pairs.json');
  for (const f of ['chart.html', 'jh-chart-engine.js']) {
    const under = ledger.peelTabLive(read(f), f);   // Dec 17 tab quotes + drawing undo layers sit on top (tests/chart-tab-live.test.js)
    assert.equal(sha(under), L[f].after, f);
    assert.equal(sha(ledger.peelDrawPro(read(f), f)), L[f].before, f);
  }
});

test('owned tools cover fib, the ranges, measure, positions and the new Bloomberg studies', () => {
  for (const k of ['fib', 'fibext', 'prange', 'drange', 'dprange', 'measure', 'longpos', 'shortpos', 'trend', 'hline', 'rect', 'text',
    'speedfan', 'pctlines', 'quadrant', 'tirone', 'raff']) assert.ok(DP.OWN[k], k);
  assert.equal(DP.OWN.fibext, 3);
  assert.equal(DP.OWN.hline, 1);
  assert.deepEqual(DP.NEW_TOOLS.map(t => t[1]).slice(0, 5), ['speedfan', 'pctlines', 'quadrant', 'tirone', 'raff']);
  assert.equal(DP.NEW_TOOLS.length, 19, 'plus the fourteen of version 2 (tests/chart-draw-studio.test.js)');
  assert.ok(DP.PALETTE.includes('#ffffff'), 'white can still be picked');
});

test('percent, quadrant and Tirone levels', () => {
  const p = DP.pctLevels(100, 200).map(x => +x.price.toFixed(4));
  assert.deepEqual(p, [100, 125, 133.3333, 150, 166.6667, 175, 200]);
  assert.deepEqual(DP.quadrantLevels(120, 80).map(q => q.price), [120, 110, 100, 90, 80]);
  const t = DP.tironeLevels(120, 90, 105);
  assert.equal(t.top, 110); assert.equal(t.center, 105); assert.equal(t.bottom, 100);
  assert.equal(t.mean, 105); assert.equal(t.regularHigh, 120); assert.equal(t.regularLow, 90);
  assert.equal(t.extremeHigh, 135); assert.equal(t.extremeLow, 75);
});

test('Raff channel: regression of closes, width = largest high or low distance', () => {
  const bars = [0, 1, 2, 3, 4].map(i => ({ time: i, close: 10 + i, high: 10 + i + (i === 2 ? 3 : 0.5), low: 10 + i - 1 }));
  const r = DP.raffChannel(bars);
  assert.ok(Math.abs(r.b - 1) < 1e-9);
  assert.ok(Math.abs(r.a - 10) < 1e-9);
  assert.equal(r.dev, 3);
  assert.equal(DP.raffChannel(bars.slice(0, 1)), null);
});

test('speed lines, fib levels, range stats and reward to risk', () => {
  assert.deepEqual(DP.speedPrices(100, 130).map(x => +x.price.toFixed(6)), [110, 120, 130]);
  const f = DP.fibPrices('fib', [{ price: 200 }, { price: 100 }]);
  assert.equal(f.find(x => x.r === 0.618).price.toFixed(1), '161.8');
  assert.equal(f.find(x => x.r === 0).price, 100);
  const e = DP.fibPrices('fibext', [{ price: 100 }, { price: 150 }, { price: 120 }]);
  assert.equal(e.find(x => x.r === 1.618).price.toFixed(1), '200.9');
  const bars = [{ time: 1, open: 10, high: 12, low: 9, close: 11, volume: 5 }, { time: 2, open: 11, high: 15, low: 10, close: 14, volume: 7 }, { time: 9, open: 1, high: 1, low: 1, close: 1, volume: 1 }];
  const s = DP.rangeStats(bars, 2, 1);
  assert.deepEqual([s.high, s.low, s.close, s.n, s.volume], [15, 9, 14, 2, 12]);
  assert.equal(DP.riskReward(100, 120, 90), 2);
  assert.equal(DP.medianStep([{ time: 0 }, { time: 86400 }, { time: 172800 }, { time: 432000 }]), 86400);
  assert.ok(DP.segDist(5, 5, 0, 0, 10, 0) === 5);
  assert.equal(DP.fmtNum(1.5e9), '1.50B');
  assert.equal(DP.spanText(86400 * 30), '30d');
});
