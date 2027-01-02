'use strict';
// World growth monitor page (jh-world-growth.js on world-growth.html), from justhodl-world-growth (OECD quarterly GDP growth).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const W = require(path.join(R, 'jh-world-growth.js'));
const PAGE = fs.readFileSync(path.join(R, 'world-growth.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const row = (a, n, yy, extra) => Object.assign({ a, n, q: '2026-Q3', qq: 1.05, qq_ann: 4.25, yy, yy_1q: yy - 0.1, yy_1y: yy - 0.3, avg: 2.5, pct: 40, neg4: 0, recession: false, group: false, speeding: true, cpi: 3.7, real: 0.2, stock12: 7.1 }, extra || {});
const DOC = {
  newest: '2026-Q3', counts: { countries: 3, recession: 1 }, stale: ['Russia'],
  rows: [row('USA', 'United States', 2.28), row('G20', 'G20 (world)', 3.3, { group: true, cpi: null, stock12: null }), row('IND', 'India', 8.08), row('FRA', 'France', -0.24, { qq: -0.24, recession: true, neg4: 3, stock12: 3.1 })],
  lines: { USA: { yy: ['2000-Q1', Array.from({ length: 107 }, (_, i) => 2 + Math.sin(i / 5))], qq: ['2000-Q1', Array.from({ length: 107 }, () => 0.6)] } },
  years: Array.from({ length: 37 }, (_, i) => ({ y: 1990 + i, n: 40, mid: 2 + (i % 4), rec: 10, g20: i > 8 ? 3 : null })),
  test: { early: { from: '2006-Q3', to: '2015-Q4', n: 38, areas: 28, fast: 2.21, slow: 2.94, gap: -0.73, fast_beat: 47 }, late: { from: '2016-Q1', to: '2026-Q1', n: 41, areas: 30, fast: 4.65, slow: 7.25, gap: -2.6, fast_beat: 37 }, verdict: 'no edge' },
};

test('tiles and the country table: US first, shrinking marked', () => {
  const t = W.tiles(DOC); assert.match(t, /2\.3%/); assert.match(t, /1 of 3/);
  const h = W.countriesHtml(DOC);
  assert.ok(h.indexOf("data-wg-a='USA'") < h.indexOf("data-wg-a='G20'") && h.indexOf("data-wg-a='G20'") < h.indexOf("data-wg-a='IND'"));
  assert.match(h, /▼▼/); assert.match(h, /class='dn'>-0\.2%/); assert.match(h, /Russia/);
});

test('history line, growth against inflation, years and the test', () => {
  assert.equal(W.unpack(['2026-Q1', [1, null, 3]]).length, 2);
  assert.match(W.lineSvg(W.oneSeries(DOC, 'USA', ''), 900, {}), /data-wg-line='yy'/);
  const m = W.mapSvg(DOC, 900); assert.equal((m.match(/data-wg-dot=/g) || []).length, 3);
  const y = W.yearsSvg(DOC.years, 900); assert.equal((y.match(/data-wg-y=/g) || []).length, 37); assert.match(y, /data-wg-line='g20'/);
  const tt = W.testHtml(DOC); assert.match(tt, /No edge/); assert.match(tt, /slowing third did better/); assert.equal((tt.match(/data-wg-t=/g) || []).length, 2);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-world-growth">/);
  for (const id of ['s-countries', 's-one', 's-map', 's-years', 's-test', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-world-growth.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(PAGE, /OECD \(2026\), Quarterly National Accounts/);
  assert.match(GO, /id: "WGDP"[^\n]*href: "\/world-growth\.html"/);
});
