'use strict';
// Khalid, 2026-12-16 21:25 UTC, on the second chart: "add date at the bottom and add time frame remove all lines from there and that big
// bioc dod etc should be removed. 2nd chart should have the same design as main chart. I m talking design inly keep 2nd chart chart
// and volume as they are until we test them". jh-chart-pro-main.js gives chart-pro the main chart's design inside the VIP window.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const SRC = read('jh-chart-pro-main.js');
const VOL = read('jh-chart-pro-vol.js');

function makeDoc(cls) {
  const classes = new Set();
  const el = () => ({ style: {}, classList: { add() {}, remove() {}, contains() { return false; } }, appendChild() {}, addEventListener() {}, querySelectorAll() { return []; } });
  return {
    readyState: 'complete', documentElement: { classList: { add(c) { classes.add(c); }, contains(c) { return classes.has(c); } } },
    head: el(), body: el(), getElementById() { return null; }, querySelector() { return null; }, createElement: el,
    addEventListener() {}, classes,
  };
}
function run(win) { vm.runInNewContext(SRC, Object.assign({ setInterval() { return 0; }, clearInterval() {}, setTimeout() { return 0; }, getComputedStyle() { return {}; } }, { window: win })); return win; }

test('the dock list loads it after the look and the data bridge, chart-pro.html keeps its bytes', () => {
  new vm.Script(SRC);
  assert.ok(read('jh-chart-pro-dock.js').includes('"jh-chart-pro-look", "jh-chart-pro-data", "jh-chart-pro-main"'));
  assert.ok(!read('chart-pro.html').includes('jh-chart-pro-main'));
  assert.ok(!read('chart.html').includes('jh-chart-pro-main'), 'the main chart is not touched');
});

test('only in the Second chart window (or ?look=main); chart-pro on its own keeps the full tool page', () => {
  const alone = run({ document: makeDoc(), location: { pathname: '/chart-pro.html', search: '?s=SPY' }, frameElement: null });
  assert.equal(alone.jhProMain.on, false);
  assert.ok(!alone.document.classes.has('jh-look-main'));
  const framed = run({ document: makeDoc(), location: { pathname: '/chart-pro.html', search: '?s=SPY' },
    frameElement: { closest: (s) => (s === '#jh-second' ? {} : null) } });
  assert.equal(framed.jhProMain.on, true);
  assert.ok(framed.document.classes.has('jh-look-main'));
  const asked = run({ document: makeDoc(), location: { pathname: '/chart-pro.html', search: '?s=BTC&look=main' }, frameElement: null });
  assert.equal(asked.jhProMain.on, true);
  const other = run({ document: makeDoc(), location: { pathname: '/chart.html', search: '?look=main' }, frameElement: null });
  assert.equal(other.jhProMain, undefined, 'never on the main chart page');
});

test('the extra rows, the DoD row and the big range box are hidden; the time frame buttons stay', () => {
  for (const s of ['".header"', '"#chart-tabs"', '"#chg-bar"', '"#cst-bar"', '".chart-toolbar .tool-btn"', '".signal-strip"', '".pane-header"',
    '".compare-strip"', '".jhf-stats"', '".nch-quickstats"', '".jhb-box"', '".jhb-recs"'])
    assert.ok(SRC.includes(s), s);
  assert.ok(SRC.includes('#tf-bar{display:flex!important'));
  assert.ok(SRC.includes('".app{height:100vh!important}"'), 'no gap where the header was');
});

test('lines: only H / L labels, alerts, compare lines and his own drawings stay', () => {
  const w = run({ document: makeDoc(), location: { pathname: '/chart-pro.html', search: '?look=main' }, frameElement: null });
  const P = w.jhProMain;
  for (const t of ['Hi', 'Lo', '\u{1F514} 700']) assert.ok(P.keepLine({ title: t }), t);
  for (const t of ['50 DMA', '200 DMA', 'S/R ×78', '52w high', 'Entry', '', 'AVWAP 2026-10-06 (phase begin)']) assert.ok(!P.keepLine({ title: t }), t);
  assert.ok(P.keepSeries({ priceScaleId: 'left', title: 'QQQ' }), 'compare');
  assert.ok(P.keepSeries({ color: '#e0b341', lineWidth: 2 }), 'saved trend line');
  assert.ok(P.keepSeries({ color: '#e8c86a', lineWidth: 1, lineStyle: 2 }), 'measure');
  assert.ok(!P.keepSeries({ color: '#e8c86a', lineWidth: 2, title: 'AVWAP 2026-10-06' }), 'auto AVWAP');
  assert.ok(!P.keepSeries({ color: '#22d3ee', lineWidth: 1 }), 'moving average');
  assert.ok(!P.keepSeries({ color: '#c084fc', priceScaleId: 'jhf-rs', title: 'RS vs SPY' }), 'RS line');
  assert.ok(SRC.includes('vertLines: { visible: false }, horzLines: { visible: false }'), 'no grid');
  assert.ok(SRC.includes('priceLineVisible: false'), 'no dashed last-price line');
  assert.ok(SRC.includes('/^nch-chart-\\d+$/'), 'only the price pane');
});

test('dates at the bottom: the volume panel shows the time axis and the price chart hides its own', () => {
  assert.ok(VOL.includes('classList.contains("jh-look-main")'));
  assert.ok(VOL.includes('timeScale: { visible: mainLook(), borderColor: "#2a2e39" }'));
  assert.ok(VOL.includes('H.chart.applyOptions({ timeScale: { visible: false } }); S.tsMoved = true;'));
  assert.ok(VOL.includes('if (H0 && H0.chart === S.chart) S.chart.applyOptions({ timeScale: { visible: true } });'), 'put back when the panel goes from a chart that stays');
});

test('the site menu button no longer covers the ticker, and a blank price is filled from the loaded bars', () => {
  assert.ok(SRC.includes('"#sb_btn"'), 'menu button hidden inside the window');
  assert.ok(SRC.includes('function fillPrice()'));
  assert.ok(SRC.includes('State._charts && S._charts[0]') || SRC.includes('S._charts && S._charts[0]'), 'reads the real bars');
  assert.ok(SRC.includes('VERSION: "1.0.1"'));
});
