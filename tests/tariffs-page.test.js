'use strict';
// US tariff tracker page (jh-tariffs.js on tariffs.html), from justhodl-tariffs (Census, Treasury, BEA).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const T = require(path.join(R, 'jh-tariffs.js'));
const PAGE = fs.readFileSync(path.join(R, 'tariffs.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const row = (k, n, r3, ry, chg) => ({ k, n, month: '2026-10', rate: r3, rate3: r3, rate3_y: ry, chg, rate12: r3, rate2017: 1.5, imports12: 3000, duty12: 300, share: 100, imports_chg: -2 });
const DOC = {
  newest: '2026-10', rows: [row('-', 'All countries', 10.2, 2.4, 7.8), row('5700', 'CHINA', 35, 11, 24), row('2010', 'MEXICO', 3, 0.3, 2.7)],
  products: [row('85', 'ELECTRICAL MACHINERY', 9, 3, 6)], groups: [row('0003', 'EUROPEAN UNION', 8, 1.3, 6.7)],
  hist: { '-': ['2024-01', Array.from({ length: 34 }, (_, i) => 2 + i * 0.25)] }, phist: { 85: ['2024-01', Array.from({ length: 34 }, () => 3)] },
  long: [['1947-01-01', 5.1], ['1990-01-01', 3.2], ['2026-07-01', 10.1]],
  dts: { last: '2026-12-29', d30: 30.1, d30_y: 8.2, months: Array.from({ length: 30 }, (_, i) => ['2024-' + String(1 + (i % 12)).padStart(2, '0'), 2 + i]).map((q, i) => [String(2024 + Math.floor(i / 12)) + q[0].slice(4), q[1]]) },
  movers: { up: [row('5700', 'CHINA', 35, 11, 24)], down: [] },
};

test('tiles and tables, all countries first, title case names', () => {
  const t = T.tiles(DOC); assert.match(t, /10\.2%/); assert.match(t, /\$30\.1B/); assert.match(t, /China/);
  const h = T.tableHtml(DOC.rows, 'c', 'x');
  assert.ok(h.indexOf("data-tf-c='-'") < h.indexOf("data-tf-c='5700'")); assert.match(h, />All countries</); assert.match(h, />Mexico</); assert.match(h, /class='dn'>\+24\.0/);
  assert.match(T.tableHtml(DOC.products, 'p', 'y'), /data-tf-p='85'/);
});

test('lines, change on a year, customs bars and movers', () => {
  const pts = T.unpack(DOC.hist['-']);
  assert.match(T.lineSvg(pts, 800, {}), /data-tf-line='rate'/);
  assert.match(T.lineSvg(pts, 800, { chg: true }), /points/);
  assert.match(T.lineSvg([['2026-01', 1]], 800, {}), /Too few/);
  assert.equal((T.dtsSvg(DOC, 800).match(/data-tf-dm=/g) || []).length, 30);
  assert.match(T.moversHtml(DOC), /data-tf-c='5700'/); assert.match(T.moversHtml(DOC), /None\./);
  assert.equal(T.title('BOSNIA AND HERZEGOVINA'), 'Bosnia and Herzegovina');
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-tariffs">/);
  for (const id of ['s-countries', 's-one', 's-movers', 's-products', 's-long', 's-daily', 's-groups', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-tariffs.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(GO, /id: "TARIFF"[^\n]*href: "\/tariffs\.html"/);
});
