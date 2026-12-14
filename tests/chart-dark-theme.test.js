'use strict';
// Khalid, 2026-12-13: "make the background in my system very very dark black and make the candles very dark green and very dark red and
// theur wick should be viewable. The resolution in my chart should.be just amazing" and "This is tradingview organization. Learn from it
// and improve my system organization". The byte ledger takes this layer off first (tests/fixtures/chart-dark-theme/pairs.json).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const ENGINE = read('jh-chart-engine.js'), HTML = read('chart.html'), LOOK = read('jh-chart-look.js'), AIDESK = read('jh-chart-ai-desk.js');
const LAYER = require('./fixtures/chart-dark-theme/pairs.json');

function fn(name) {
  const a = ENGINE.indexOf('  function ' + name + '(');
  const b = ENGINE.indexOf('\n  }\n', a);
  return ENGINE.slice(a, b + 4);
}

test('the dark chart is near black and the candles are deep green and red with bright wicks', () => {
  assert.ok(ENGINE.includes('function pal(){ return dark?{bg:"#000000",'));
  const box = { UP: '#089981', DN: '#f23645', dark: true };
  vm.runInNewContext(fn('cnd') + ';out=cnd();', box);
  assert.deepEqual(Object.keys(box.out), ['up', 'dn', 'bu', 'bd', 'wu', 'wd']);
  const lum = (h) => { const n = parseInt(h.slice(1), 16); return 0.2126 * (n >> 16) + 0.7152 * ((n >> 8) & 255) + 0.0722 * (n & 255); };
  assert.ok(lum(box.out.up) < lum(box.UP) && lum(box.out.dn) < lum(box.DN), 'bodies darker than before');
  assert.ok(lum(box.out.wu) > lum(box.out.bu) && lum(box.out.wd) > lum(box.out.bd), 'wicks brighter than the bodies');
  box.dark = false; vm.runInNewContext('out=cnd();', box);
  assert.equal(box.out.up, box.UP, 'the light theme keeps its colours');
});

test('every candle series takes the candle palette, bars keep the plain colours', () => {
  assert.ok(!/addCandlestickSeries\(\{upColor:[^}]*?:UP,downColor:DN/.test(ENGINE), 'no candle series left on the old colours');
  assert.ok(ENGINE.includes('mainSeries.applyOptions(kind==="bars"||kind==="hlc"?{ upColor:UP, downColor:DN }:{'));
});

test('the volume profile is drawn at the screen pixel density', () => {
  const body = fn('drawVP');
  assert.ok(body.includes('cv.width=Math.round(w*dpr)') && body.includes('ctx.setTransform(dpr,0,0,dpr,0,0)'));
});

test('range row: 1D 5D 1M 3M 6M YTD 1Y 5Y All at the bottom left, off the top bar', () => {
  const chips = fn('viewChipHtml');
  for (const v of ['1d', '5d', '1m', '3m', '6m', 'ytd', '1y', '5y', 'all']) assert.ok(chips.includes('["' + v + '","'), v);
  assert.ok(ENGINE.includes('tabs.innerHTML="<span id=rngbar></span>"+items.map('));
  assert.ok(!/"<span class=sep><\/span>"\+\n\s*viewChipHtml\(\)\+/.test(ENGINE), 'the top bar no longer carries the ranges');
  assert.ok(fn('setViewMode').includes('want=next==="1d"?"5m":"15m"'), '1D and 5D use intraday bars');
});

test('the YTD range starts on January 1 and 1D counts one session', () => {
  const day = 86400, bars = [];
  for (let d = 0; d < 400; d++) bars.push({ time: Date.UTC(2025, 0, 1) / 1000 + d * day });
  const box = { lastBars: bars, chart: { timeScale: () => ({ applyOptions() {}, setVisibleLogicalRange(r) { box.r = r; }, fitContent() {} }) },
    barTimeSec: (b) => b.time, rightPadBars: () => 0, plotWidthPx: () => 800, applyScreenFit() {} };
  vm.runInNewContext(fn('applyRangeYears') + fn('applyRangeYtd') + fn('applyRangeSessions') + ';applyRangeYtd();', box);
  assert.equal(new Date(bars[Math.ceil(box.r.from)].time * 1000).toISOString().slice(0, 10), '2026-01-01');
  vm.runInNewContext('applyRangeSessions(1);', box);
  assert.equal(box.r.from, 399);
});

test('the symbol card shows the latest volume against its 30-bar average', () => {
  const bars = Array.from({ length: 40 }, (_, i) => ({ volume: i === 39 ? 2e6 : 1e6 }));
  const box = { d: bars };
  vm.runInNewContext(fn('volVsAvg') + ';out=volVsAvg(d);', box);
  assert.ok(box.out.includes('VOLUME 2.00M') && box.out.includes('2.00×') && box.out.includes('30-BAR AVG 1.00M'));
  vm.runInNewContext('out=volVsAvg(d.slice(0,10));', box);
  assert.equal(box.out, '', 'too few bars shows nothing');
});

test('chart.html asks for the new engine and the page chrome follows the black theme', () => {
  const tag = HTML.match(/<script src="\/jh-chart-engine\.js\?[^"]+"><\/script>/)[0];
  assert.ok(tag.includes('&rvw=20261213b&dk=20261213b&'));
  assert.ok(LOOK.includes('var D = "html[data-theme=dark] ";') && LOOK.includes('"{--bg:#000000;--raised:#0a0b0e;'));
  assert.ok(LOOK.includes('#rngbar'));
  assert.match(AIDESK, /s\.src = "\/jh-chart-look\.js\?v=\d+";/);
});

test('the ledger takes this layer off first: what stood before is the chart as the reversal-views layer left it', () => {
  const below = require('./fixtures/chart-reversal-views/pairs.json');
  for (const [f, raw] of [['jh-chart-engine.js', ENGINE], ['chart.html', HTML]]) {
    assert.equal(sha(ledger.peelFormula(raw, f)), LAYER[f].after, f);   // the formula layer (2026-12-14) sits on top
    const before = ledger.peelDarkTheme(raw, f);
    assert.equal(sha(before), LAYER[f].before, f);
    assert.ok(!before.includes('function cnd(') && !before.includes('&dk='), f);
    assert.equal(LAYER[f].before, below[f].after, f + ' sits on the layer below');
  }
});

test('1D/5D put the range row back when the symbol has no intraday bars', () => {
  const eng = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-engine.js'), 'utf8');
  assert.ok(eng.includes('Promise.resolve(load()).then(function(){ if(tf!==want){ viewMode=prevView; rangeTfBack=null; paintRng();'));
});
