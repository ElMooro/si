// 2026-12-17 (Khalid: "Add percent change from a year ago to all charts in my system"): every month-by-month chart drawn
// by jh-month-charts.js carries its own Level / YoY switch.
const test = require('node:test');
const assert = require('node:assert/strict');
const MC = require('../jh-month-charts.js');

function rows() {
  const out = [];
  for (let y = 2020; y < 2023; y++) for (let m = 1; m <= 12; m++) out.push({ m: y + '-' + String(m).padStart(2, '0'), sales: 100 + (y - 2020) * 12 + m, rate: 3 + (y - 2020), flow: (m % 2 ? 5 : -5) });
  return out;
}

test('a level above zero gets YoY %, a rate or a line across zero gets the change in its own units', () => {
  assert.equal(MC.yoyKind(rows(), { title: 'Sales', series: [['sales', 'Sales']] }), 'pct');
  assert.equal(MC.yoyKind(rows(), { title: 'Rate', unit: 'pc', series: [['rate', 'Rate']] }), 'pts');
  assert.equal(MC.yoyKind(rows(), { title: 'Flow', series: [['flow', 'Flow']] }), 'pts');
  assert.equal(MC.yoyKind(rows(), { title: 'Sales, change from a year ago', unit: '%', series: [['sales', 'x']] }), '', 'a chart that already shows a year change gets no second one');
});

test('the figures are the same month a year earlier', () => {
  const y = MC.yoyRows(rows(), { series: [['sales', 'Sales']] }, 'pct');
  const dec22 = y.find(r => r.m === '2022-12');
  assert.ok(Math.abs(dec22.sales - (136 / 124 - 1) * 100) < 1e-9);
  assert.equal(y.find(r => r.m === '2020-06').sales, null, 'no year-ago print in the first year');
  const p = MC.yoyRows(rows(), { series: [['rate', 'Rate']] }, 'pts');
  assert.equal(p.find(r => r.m === '2022-03').rate, 1);
});

test('every chart carries the switch, and the year-ago view reads its own units', () => {
  const lvl = MC.lineSvg('a', rows(), { title: 'Sales', series: [['sales', 'Sales']] }, 'all', 640);
  assert.match(lvl, /data-mc-view="a:lvl" aria-pressed="true"/);
  assert.match(lvl, /data-mc-view="a:yoy" aria-pressed="false"[^>]*>YoY %</);
  MC.views.b = 'yoy';
  const pct = MC.lineSvg('b', rows(), { title: 'Sales', series: [['sales', 'Sales']] }, 'all', 640);
  assert.match(pct, /data-mc-view="b:yoy" aria-pressed="true"/);
  assert.match(pct, /class="mc-val"[^>]*>\+9\.7%/);
  MC.views.c = 'yoy';
  const pts = MC.lineSvg('c', rows(), { title: 'Rate', unit: 'pc', series: [['rate', 'Rate']] }, 'all', 640);
  assert.match(pts, />YoY chg</);
  assert.match(pts, /class="mc-val"[^>]*>\+1\.0 pts/);
});

test('pressing the switch redraws the chart at the span it was drawn with', () => {
  const ls = {};
  const doc = { addEventListener: (t, f) => { ls[t] = f; }, querySelectorAll: () => [] };
  let got = 'none';
  MC.lineSvg('d', rows(), { title: 'Sales', series: [['sales', 'Sales']] }, '5', 640);
  MC.wire({ document: doc }, () => null, span => { got = span; });
  ls.click({ target: { closest: sel => sel === '[data-mc-view]' ? { getAttribute: () => 'd:yoy' } : null } });
  assert.equal(MC.views.d, 'yoy');
  assert.equal(got, '5');
});
