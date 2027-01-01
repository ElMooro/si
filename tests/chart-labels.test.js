'use strict';
// Khalid, 2027-01-01 17:21 UTC: "In a lot of indicators when you have writings like this it blocks the most current data . Like i cant see it".
// jh-chart-labels.js stands between the chart library and everything that draws, so a name can never reach the plot, whoever adds it.
const test = require('node:test'), assert = require('node:assert'), fs = require('fs'), path = require('path'), vm = require('vm'), crypto = require('crypto');
const R = path.join(__dirname, '..'), read = f => fs.readFileSync(path.join(R, f), 'utf8'), sha = t => crypto.createHash('sha256').update(t).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');

function library() {                                                                       // the library's behaviour that matters here: a frozen namespace, class methods, copies of options
  const seen = [];
  class Line { constructor(o) { this.o = { ...o }; seen.push(this.o); } options() { return { ...this.o }; } applyOptions(q) { Object.assign(this.o, q); } }
  class Series { constructor(o) { this.o = { lastValueVisible: true, visible: true, ...o }; seen.push(this.o); this.lines = []; }
    options() { return { ...this.o }; } applyOptions(q) { Object.assign(this.o, q); } setData(d) { this.d = d; } update(p) { this.d.push(p); }
    createPriceLine(o) { const l = new Line({ axisLabelVisible: true, ...o }); this.lines.push(l); return l; } removePriceLine(l) { this.lines = this.lines.filter(x => x !== l); }
    priceFormatter() { return { format: x => x.toFixed(2) }; } priceToCoordinate() { return 10; } setMarkers() {} }
  class Chart { addLineSeries(o) { return new Series(o); } addHistogramSeries(o) { return new Series(o); } addAreaSeries(o) { return new Series(o); } addBaselineSeries(o) { return new Series(o); } addCandlestickSeries(o) { return new Series(o); } addBarSeries(o) { return new Series(o); }
    removeSeries() {} remove() {} subscribeCrosshairMove(f) { this.move = f; } priceScale() { return { width: () => 70 }; } }
  return { lc: Object.freeze({ createChart: () => new Chart(), LineStyle: Object.freeze({ Solid: 0 }) }), seen, Chart };
}
function boot() {
  const L = library(), box = { LightweightCharts: L.lc };
  vm.runInNewContext(read('jh-chart-labels.js'), { window: box, requestAnimationFrame: () => 1, document: { getElementById: () => null }, setTimeout, clearTimeout, getComputedStyle: () => ({}) });
  const el = { addEventListener() {}, closest: () => null, isConnected: true }, chart = box.LightweightCharts.createChart(el, {});
  return { ...L, box, chart, rows: () => JSON.parse(JSON.stringify(box.JHLabels.rows(chart).map(r => [r.name, r.text]))) };
}

test('no name reaches the library, by any door, and the code that wrote it still reads it back', () => {
  const B = boot(), c = B.chart;
  const made = ['addLineSeries', 'addHistogramSeries', 'addAreaSeries', 'addBaselineSeries', 'addCandlestickSeries', 'addBarSeries'].map((m, i) => c[m]({ title: 'name ' + i, color: '#fff' }));
  made.forEach((s, i) => { s.setData([{ time: 1, value: i }, { time: 2, value: i + 0.5 }]); assert.equal(s.options().title, 'name ' + i); });
  made[0].applyOptions({ title: 'renamed', lineWidth: 3 });
  const pl = made[1].createPriceLine({ price: 7, title: 'POC' }); pl.applyOptions({ title: 'VAL', price: 8 });
  assert.equal(pl.options().title, 'VAL'); assert.equal(pl.options().price, 8); assert.equal(made[0].options().lineWidth, 3);
  B.seen.forEach(o => assert.ok(!o.title, JSON.stringify(o)));
  assert.deepEqual(B.rows().slice(0, 3), [['renamed', '0.50'], ['name 1', '1.50'], ['VAL', '8.00']]);
});

test('the key follows what the axis shows: cleared, hidden and removed names leave it', () => {
  const B = boot(), c = B.chart, a = c.addLineSeries({ title: 'growth score' }), b = c.addLineSeries({ title: 'inflation' }), d = c.addLineSeries({ title: 'guide', lastValueVisible: false }), e = c.addHistogramSeries({ title: 'risk score' });
  [a, b, d, e].forEach(s => s.setData([{ time: 1, value: 1 }, { time: 2 }]));                    // an empty last point: the last reading counts
  assert.deepEqual(B.rows().map(r => r[0]), ['growth score', 'inflation', 'risk score']);
  a.applyOptions({ title: '' }); assert.deepEqual(B.rows().map(r => r[0]), ['inflation', 'risk score']);
  b.applyOptions({ visible: false }); assert.deepEqual(B.rows().map(r => r[0]), ['risk score']);
  e.update({ time: 3, value: -2, color: '#f00' }); assert.deepEqual(B.rows(), [['risk score', '-2.00']]); assert.equal(B.box.JHLabels.rows(c)[0].color, '#f00');
  const pl = e.createPriceLine({ price: 3, title: 'H 3.00' }); assert.deepEqual(B.rows()[1], ['H 3.00', '']);      // a name that holds its number says it once
  e.removePriceLine(pl); c.removeSeries(e); assert.deepEqual(B.rows(), []);
});

test('big numbers read as on the axis and fixed guide lines are marked as such', () => {
  const B = boot(), s = B.chart.addLineSeries({ title: 'Vol MA 20' }), g = B.chart.addLineSeries({ title: 'OB' });
  s.setData([1, 2, 3, 4, 5, 6].map(i => ({ time: i, value: 24976155000 + i }))); g.setData([1, 2, 3, 4, 5, 6].map(i => ({ time: i, value: 70 })));
  assert.deepEqual(B.rows(), [['Vol MA 20', '24.98B'], ['OB', '70.00']]);
  assert.deepEqual([...B.box.JHLabels.rows(B.chart)].map(r => !!r.flat), [false, true]);
});

test('layers that wrap the chart class later (year-ago views) keep working and the key reads what they draw', () => {
  const B = boot(), P = B.Chart.prototype, f = P.addLineSeries;
  P.addLineSeries = function (o) { const s = f.call(this, o), set = s.setData; s.setData = d => set.call(s, d.map(p => ({ ...p, value: p.value * 100 }))); return s; };
  const c = B.chart, s = c.addLineSeries({ title: 'x' }); s.setData([{ time: 1, value: 0.5 }]);
  assert.deepEqual(B.rows(), [['x', '50.00']]);
});

test('words a study writes on the price chart step off the newest bars', () => {
  const A = boot().box.JHLabels.away, bars = [100, 107, 114].map(x => ({ x, hi: 50, lo: 90 }));
  const tag = A({ l: 100, r: 130, t: 60, b: 72 }, bars, 95, []); assert.equal(tag.x, 0); assert.ok(60 + tag.y + 12 <= 47 || 60 + tag.y >= 93, 'a short tag goes over or under the bars');
  const long = A({ l: 20, r: 300, t: 60, b: 72 }, bars, 95, []); assert.ok(300 + long.x <= 95 || 20 + long.x === 2); assert.equal(long.y, 0);
  assert.equal(A({ l: 100, r: 130, t: 10, b: 22 }, bars, 95, []), null); assert.equal(A({ l: 125, r: 150, t: 60, b: 72 }, bars, 95, []), null);
  const two = A({ l: 100, r: 130, t: 60, b: 72 }, bars, 95, [{ l: 100, r: 130, t: 60 + tag.y, b: 72 + tag.y }]); assert.notEqual(two.y, tag.y);
  assert.match(read('jh-chart-engine.js'), /if\(window\.JHLabels&&JHLabels\.clear\) JHLabels\.clear\(svg,\{bars:lastBars,xy:xy\}\);/);
});

test('chart.html loads it straight after the library and before everything that draws', () => {
  const html = read('chart.html'), lib = html.indexOf('/lightweight-charts.standalone.production.js"></script>'), own = html.indexOf('<script src="/jh-chart-labels.js'), next = html.indexOf('<script', lib + 10);
  assert.ok(lib > 0 && own === next, 'nothing may stand between the library and jh-chart-labels.js');
  assert.ok(own < html.indexOf('/jh-chart-engine.js'));
  const L = require('./fixtures/chart-labels/pairs.json')['chart.html'];
  assert.equal(sha(html), L.after); assert.equal(sha(ledger.peelLabels(html, 'chart.html')), L.before);
});

test('the strip of an indicator window takes the key in when it is rewritten', () => {
  assert.match(read('jh-chart-indyoy.js'), /L\.row\.textContent = ""; if \(pane\.__jhkey\) L\.row\.appendChild\(pane\.__jhkey\)/);
});

test('the price chart keeps its bars clear: its names have a row over the chart, and on a phone its buttons stay off the newest bars', () => {
  const s = read('jh-chart-labels.js'), st = read('jh-chart-structure.js');
  assert.match(s, /document\.getElementById\("stage"\)[^\n]*put\(box,at\.parentNode,at\)/); assert.ok(!/leg-row\[data-kind=vol\]/.test(s), 'not in the legend, which lies on the bars');
  assert.match(s, /@media\(max-width:760px\)[\s\S]*html:not\(\.jh-struct-open\) \.jh-desk>div:first-child,html:not\(\.jh-struct-open\) #vol-tools\{display:none!important\}/);
  assert.match(st, /classList\.toggle\("jh-struct-open", !!open\)/); assert.match(read('jh-chart-distribution.js'), /jh-chart-structure\.js\?v=20270101/);
});

test('a long word of a mark stands once per run and never on the newest bars; the dot stays and the row over the chart names it', () => {
  const B = boot().box.JHLabels.words, times = Array.from({ length: 100 }, (_, i) => i + 1), m = (time, text) => ({ time, position: 'belowBar', color: '#ab47bc', shape: 'circle', text });
  const r = JSON.parse(JSON.stringify(B([m(60, 'Congress'), m(62, 'Congress'), m(64, 'TOP'), m(80, 'Congress'), m(95, 'Congress'), m(99, 'TOP')], times, 8)));
  assert.deepEqual(r.marks.map(x => x.text), ['Congress', '', 'TOP', 'Congress', '', 'TOP']); assert.deepEqual(r.said, [{ name: 'Congress', color: '#ab47bc' }]); assert.ok(r.marks.every(x => x.shape === 'circle'));
  assert.deepEqual(JSON.parse(JSON.stringify(B([], times, 8))), { marks: [], said: [] });
});
