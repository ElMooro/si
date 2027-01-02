'use strict';
// jh-top-chart.js: a chart at the top of the table pages that opened with only tables.
// 2026-12-13 (Khalid: "Keep working on both"; standing ask 2026-12-12: "Always think if the best visuals to interpret the
// engine data and make sure it goes at least back to 1996 and add year change"). Checked on the engines' real documents
// as published on 2026-12-13, trimmed to the fields the charts read.
const test = require('node:test'), assert = require('node:assert'), fs = require('fs'), path = require('path');
const T = require('../jh-top-chart.js');
const DOCS = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/top-chart/docs-20261213.json'), 'utf8'));
const SRC = fs.readFileSync(path.join(__dirname, '..', 'jh-top-chart.js'), 'utf8');

function build(page) {
  const cfg = T.PAGES[page], d = {};
  cfg.docs.forEach((k) => { assert.ok(DOCS[k], page + ' fixture ' + k); d[k] = DOCS[k]; });
  return cfg.build(d);
}

test('every listed page draws at least one chart from its own engine documents', () => {
  assert.equal([...SRC].findIndex((c) => c.charCodeAt(0) > 127), -1, 'ASCII only');
  const pages = Object.keys(T.PAGES);
  assert.equal(pages.length, 12);
  for (const p of pages) {
    assert.ok(fs.existsSync(path.join(__dirname, '..', p)), p + ' exists');
    const specs = build(p);
    assert.ok(specs.length >= 1, p);
    for (const s of specs) {
      assert.ok(s.title && s.read, p + ' card has a title and a reading');
      const svg = T.svg(s, 560);
      assert.match(svg, /^<svg [^>]*viewBox="0 0 560 \d+"/);
      assert.ok(!/NaN|undefined|Infinity/.test(svg), p + ' ' + s.title + ' draws clean numbers');
    }
  }
  assert.equal(T.PAGES['correlation.html'], undefined, 'correlation.html is byte-pinned and left alone');
});

test('the S&P 500 page reaches back to 1950 with the change from a year earlier', () => {
  const [line, sectors] = build('sp500.html');
  assert.equal(line.type, 'line'); assert.ok(line.log);
  assert.equal(line.series[0].points[0][0], '1950-01');
  assert.ok(line.yc.length >= line.series[0].points.length - 12);
  const jan51 = line.yc.find((p) => p[0] === '1951-01'), s = line.series[0].points;
  assert.ok(Math.abs(jan51[1] - (s[12][1] / s[0][1] - 1) * 100) < 1e-9);
  assert.match(line.read, /^The S&P 500 is at 7,066, \+3\.2% from a year earlier\. It was higher than a year before in 57 of 76 years since 1950\.$/);
  assert.equal(sectors.rows[0][0], 'Technology', 'largest sector first');
  for (let i = 1; i < sectors.rows.length; i++) assert.ok(sectors.rows[i - 1][1] >= sectors.rows[i][1]);
});

test('rankings put the leaders first and read the right fields', () => {
  // The fixture was published 2026-12-13 with a mistyped trade date of 2026-12-21; judge it on that day, not the real clock.
  const RealDate = Date;
  global.Date = class extends RealDate { constructor(...a) { super(...(a.length ? a : ['2026-12-13T12:00:00Z'])); } static now() { return new RealDate('2026-12-13T12:00:00Z').getTime(); } };
  let ins;
  try { ins = build('insider-clusters.html'); } finally { global.Date = RealDate; }
  const top = ins.find((s) => s.type === 'hbars');
  for (let i = 1; i < top.rows.length; i++) assert.ok(top.rows[i - 1][1] >= top.rows[i][1], 'largest cluster first');
  const wk = ins.find((s) => s.type === 'bars'), today = new Date().toISOString().slice(0, 10);
  assert.ok(wk.cats.length >= 3);
  assert.ok(!/2026-12-21/.test(wk.read), 'a week after today (a mistyped trade date) is left out');
  void today;
  const [beat] = build('earnings.html');
  assert.deepEqual(beat.rows.map((r) => r[0]), ['Large companies', 'Mid-size', 'Small', 'Micro']);
  assert.equal(beat.rows[0][1], 78.4);
  const [aa, bb] = build('analyst-actions.html');
  assert.ok(aa.mirror); assert.equal(aa.series.filter((s) => s.neg).length, 2, 'downgrades and cuts drawn below zero');
  assert.equal(bb.rows[0][0], 'RBLX');
  const [f13] = build('13f.html');
  assert.equal(f13.rows[0][0], 'Technology'); assert.ok(!f13.rows.some((r) => /Unclassified/.test(r[0])));
  const [bonds] = build('bonds.html');
  assert.equal(bonds.rows[0][0], 'US 10Y', 'US first'); assert.ok(!bonds.rows.some((r) => / - /.test(r[0])), 'spreads stay out of the yield chart');
});

test('history charts carry their full engine history', () => {
  const [dix, gex] = build('options.html');
  assert.equal(dix.series[0].points[0][0], '2011-05'); assert.equal(dix.series[1].axis, 'r');
  assert.equal(gex.cats.length, 60);
  const [cr] = build('credit-before-equity.html');
  assert.equal(cr.series[0].name, 'US high yield'); assert.equal(cr.series[0].points[0][0], '2021-07');
  assert.equal(cr.yc.length, cr.series[0].points.length - 12); assert.equal(cr.ycUnit, 'bp');
  const [yc] = build('yield-curve.html');
  assert.deepEqual(yc.series[0].points.map((p) => p[0]).slice(0, 4), ['1M', '3M', '6M', '1Y']);
});

test('helpers: year change, month ends and weeks', () => {
  assert.deepEqual(T.yearChange([['a', 100], ['b', 110], ['c', 121]], 1, false).map((p) => +p[1].toFixed(6)), [10, 10]);
  assert.deepEqual(T.yearChange([['a', 300], ['b', 250]], 1, true), [['b', -50]]);
  const m = T.monthEnds(['2026-01-02', '2026-01-30', '2026-02-02'], [1, 3, 5]);
  assert.deepEqual(m, [{ m: '2026-01', last: 3, avg: 2 }, { m: '2026-02', last: 5, avg: 5 }]);
  assert.equal(T.weekOf('2026-12-13'), '2026-12-07'); assert.equal(T.weekOf('2026-12-07'), '2026-12-07');
  assert.equal(T.pageName({ location: { pathname: '/sp500.html' } }), 'sp500.html');
});
