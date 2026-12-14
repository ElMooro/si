'use strict';
// 2026-12-14, Khalid: "When i put the mouse or browser over an indicator there is a line that hoover over the indicator it should also
// hoover over the chart so i see what happened to the chart in that specific indicator figure". One date line across every pane.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const R = path.join(__dirname, '..');
const ENGINE = fs.readFileSync(path.join(R, 'jh-chart-engine.js'), 'utf8');
const HTML = fs.readFileSync(path.join(R, 'chart.html'), 'utf8');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const LAYER = require('./fixtures/chart-crosshair-sync/pairs.json');
const PANELS = require('./fixtures/chart-panels/pairs.json');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');

test('chart.html asks for the new engine and the ledger takes this layer off onto the panels layer', () => {
  assert.ok(HTML.includes('&cp=20261214&xs=20261214&'));
  for (const [f, now] of [['jh-chart-engine.js', ENGINE], ['chart.html', HTML]]) {
    const raw = ledger.peelRsRollover(now, f);
    assert.equal(sha(raw), LAYER[f].after, f);
    const before = ledger.peelCrosshairSync(raw, f);
    assert.equal(sha(before), LAYER[f].before, f);
    assert.equal(LAYER[f].before, PANELS[f].after, f + ' sits on the panels layer');
  }
});

function mockChart(name, log) {
  const c = { name, subs: [], series: [] };
  c.addLineSeries = function () { const s = { setData() {}, update() {} }; c.series.push(s); return s; };
  c.addCandlestickSeries = c.addLineSeries;
  c.addHistogramSeries = c.addLineSeries;
  c.removeSeries = function () {};
  c.subscribeCrosshairMove = function (fn) { c.subs.push(fn); };
  c.timeScale = function () { return { subscribeVisibleLogicalRangeChange() {}, setVisibleLogicalRange() {} }; };
  c.setCrosshairPosition = function (v, t, s) { log.push([name, 'set', v, t, c.series.indexOf(s)]); c.subs.forEach((fn) => fn({ time: t })); };
  c.clearCrosshairPosition = function () { log.push([name, 'clear']); };
  c.hover = function (t) { c.subs.forEach((fn) => fn(t == null ? {} : { time: t })); };
  return c;
}

test('hovering an indicator pane puts the same date on the price chart and the other panes, with each value', () => {
  const start = ENGINE.indexOf('  function bindSync(c){');
  const end = ENGINE.indexOf('  function wipe(){ observationAxes');
  assert.ok(start > 0 && end > start);
  const code = ENGINE.slice(start, end);
  const log = [];
  const main = mockChart('price', log), rsi = mockChart('rsi', log), macd = mockChart('macd', log);
  const make = new Function('chart', 'chart2', 'chart3', 'chart4', 'oscCharts', 'mainSeriesRef',
    'var syncing=false; var mainSeries=null;' + code + '; return { bindSync: bindSync, setMain: function (s) { mainSeries = s; } };');
  const osc = [];
  const api = make(main, null, null, null, osc);
  api.bindSync(main);
  const vol = main.addHistogramSeries(); vol.setData([{ time: 1, value: 900 }, { time: 2, value: 800 }]);
  const candles = main.addCandlestickSeries(); candles.setData([{ time: 1, close: 101 }, { time: 2, close: 104 }]);
  api.setMain(candles);
  for (const c of [rsi, macd]) { api.bindSync(c); osc.push(c); }
  const pad = rsi.addLineSeries(); pad.setData([{ time: 1 }, { time: 2 }]);
  const line = rsi.addLineSeries(); line.setData([{ time: 1, value: 40 }, { time: 2, value: 62 }]);
  const m = macd.addLineSeries(); m.setData([{ time: 2, value: -0.5 }]);

  rsi.hover(2);
  assert.deepEqual(log, [['price', 'set', 104, 2, 1], ['macd', 'set', -0.5, 2, 0]]);   // the candle close, not volume; no echo back to rsi
  log.length = 0;
  main.hover(1);
  assert.deepEqual(log, [['rsi', 'set', 40, 1, 1], ['macd', 'clear']]);                  // macd has no value on day 1
  log.length = 0;
  macd.hover(null);
  assert.deepEqual(log, [['price', 'clear'], ['rsi', 'clear']]);                         // leaving a pane clears the line everywhere
  log.length = 0;
  rsi.removeSeries(line);
  main.hover(2);
  assert.deepEqual(log, [['rsi', 'clear'], ['macd', 'set', -0.5, 2, 0]]);                // a removed series is never used
});
