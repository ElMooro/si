// Khalid, Dec 17 2026 21:27 UTC (photo of the Windows app's range row): "Add 10 Y and 20Y and 30Y between 5Y and All .
// Also remove the chart tools and the time from that lower band".
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const vm = require('vm');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const root = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(root, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ENGINE = read('jh-chart-engine.js');

test('the range row has 10Y, 20Y and 30Y between 5Y and All, each a years range that falls back to all history', () => {
  const row = ENGINE.slice(ENGINE.indexOf('var views=[["screen"'), ENGINE.indexOf('];', ENGINE.indexOf('var views=[["screen"')));
  const ids = [...row.matchAll(/\["([a-z0-9]+)","/g)].map((m) => m[1]);
  assert.deepEqual(ids, ['screen', '1d', '5d', '1m', '3m', '6m', 'ytd', '1y', '5y', '10y', '20y', '30y', 'all']);
  for (const y of [10, 20, 30]) assert.match(ENGINE, new RegExp('if\\(viewMode==="' + y + 'y"\\) return applyRangeYears\\(' + y + '\\);'));
  // applyRangeYears starts at the first bar inside the window, or at bar 0 when history is shorter
  const fn = ENGINE.slice(ENGINE.indexOf('function applyRangeYears(years){'), ENGINE.indexOf('function applyRangeYtd'));
  assert.match(fn, /from=0|from = 0|var from/);
  // the bar width floor drops so 20Y, 30Y and All fit a long daily record (ops 8886 found them stopping at ~11 years)
  assert.match(ENGINE, /function fitBarFloor\(cnt\)\{/);
  assert.match(fn, /fitBarFloor\(n-from\+8\);/);
  assert.match(ENGINE, /var nA=\(lastBars\|\|\[\]\)\.length\|\|1;\n    fitBarFloor\(nA\+8\);/);
});

test('the bar count moves to the All button once the status line is hidden', () => {
  assert.match(ENGINE, /function allTitle\(\)\{ var n=\(lastBars&&lastBars\.length\)\|\|0; return "All history"/);
  assert.match(ENGINE, /\["all","All",allTitle\(\)\]/);
  assert.match(ENGINE, /allB=rngB&&rngB\.querySelector\?rngB\.querySelector\("\[data-view=all\]"\):null; if\(allB\) allB\.title=allTitle\(\);/);
  const html = read('chart.html');
  assert.match(html, /\n\.foot\{display:none!important\}\n/);
  assert.match(html, /&dund=20261217&rgy=20261217&/);
});

test('the quick bar no longer sits in the range row on the main chart, and keeps its tools API', () => {
  const removed = [];
  const strip = { id: 'jhqb', remove() { removed.push('jhqb'); } };
  const doc = { readyState: 'complete', getElementById: (id) => (id === 'jhqb' ? strip : null), addEventListener() {}, querySelector: () => null, createElement: () => ({ style: {}, setAttribute() {}, appendChild() {} }), head: { appendChild() {} } };
  const c = { document: doc, location: { pathname: '/chart.html' }, localStorage: { getItem: () => null, setItem() {} }, setTimeout, setInterval, clearInterval, MutationObserver: function () { this.observe = () => {}; }, console };
  c.window = c;
  vm.runInNewContext(read('jh-chart-quickbar.js'), c);
  assert.equal(c.JHChartQuickbar.VERSION, '1.2.0');
  assert.deepEqual(removed, ['jhqb']);
  assert.equal(typeof c.JHChartQuickbar.pick, 'function');
  assert.equal(typeof c.JHChartQuickbar.goToDate, 'function');
});

test('the ledger takes this layer off first', () => {
  const L = require('./fixtures/chart-range-years/pairs.json');
  for (const f of ['chart.html', 'jh-chart-engine.js']) {
    assert.equal(sha(ledger.peelSixInd(read(f), f)), L[f].after, f);   // Dec 18 six indicators layer sits on top (tests/chart-six.test.js)
    assert.equal(sha(ledger.peelRangeYears(read(f), f)), L[f].before, f);
  }
});
