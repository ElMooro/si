'use strict';
// Forward rates and currency forwards (jh-forwards.js on forwards.html), built from data/world-curves.json only.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-forwards.js'));
const PAGE = fs.readFileSync(path.join(R, 'forwards.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const US = { cc: 'US', n: 'United States', now: [[0.25, 4.0], [1, 3.8], [2, 3.6], [5, 3.7], [10, 4.1], [30, 4.6]], ago: [[0.25, 4.5], [1, 4.4], [2, 4.2], [5, 4.1], [10, 4.3], [30, 4.6]], src: ['US Treasury'] };
const JP = { cc: 'JP', n: 'Japan', now: [[1, 0.9], [2, 1.1], [5, 1.4], [10, 1.9], [20, 2.8], [30, 3.2]], ago: [] };
const DOC = { as_of: '2026-12-29', curves: [JP, US],
  lines: [{ id: 'CUSJPON', fx: { v: 155.0 } }],
  carry: [{ a: 'US', b: 'JP', n: 'Dollar against yen', pair: 'USDJPY', y1: -3.2, gaps: { on: ['CUSJPON', 3.4, -0.5, '2026-12-29'] }, paid: { won: 71, n: 300 } }] };

test('a forward rate makes rolling the short bond and holding the long one pay the same', () => {
  const f = F.forward(US.now, 1, 1);
  const back = Math.pow(1.038, 1) * Math.pow(1 + f / 100, 1);
  assert.ok(Math.abs(back - Math.pow(1.036, 2)) < 1e-12, f);
  assert.equal(F.forward(US.now, 0, 2), 3.6);
  assert.equal(F.forward(US.now, 20, 20), null);           // past the curve
  assert.ok(Math.abs(F.at(US.now, 3) - (3.6 + 0.1 / 3)) < 1e-9);
});

test('rows put the US first and compare last year\'s 1-year-in-1-year with today\'s 1-year rate', () => {
  const rs = F.rows(DOC);
  assert.equal(rs[0].cc, 'US');
  assert.ok(Math.abs(rs[0].told - F.forward(US.ago, 1, 1)) < 1e-12 && Math.abs(rs[0].miss - (3.8 - rs[0].told)) < 1e-12);
  assert.equal(rs[1].told, null);                         // no curve a year ago
  assert.match(F.headline(rs), /^US: the curve prices the 1-year rate down/);
  assert.match(F.tableHtml(rs), /data-fw-cc='US'[\s\S]*data-fw-cc='JP'/);
});

test('the chart draws today, a year ago and the curves priced ahead', () => {
  const svg = F.chartSvg(US, 800);
  for (const k of ['now', 'ago', 'f1', 'f5']) assert.ok(svg.includes("data-fw-line='" + k + "'"), k);
  assert.equal(F.forwardCurve(US.now, 1)[0][0], 0.25);
});

test('currency forwards pass on the rate gap and show what the currency did', () => {
  const fr = F.fxRows(DOC);
  assert.equal(fr.length, 1);
  assert.ok(Math.abs(fr[0].f12 - 155 * (1 - 0.034)) < 1e-9 && Math.abs(fr[0].f3 - 155 * (1 - 0.0085)) < 1e-9);
  const h = F.fxHtml(fr);
  assert.match(h, /-3\.4%/);
  assert.match(h, /71% of 300 stretches/);
});

test('the page and GO carry the desk', () => {
  for (const id of ['fw-read', 'fw-rates', 'fw-chart', 'fw-fx', 'fw-status']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /JHForwards\.mount\(window\)/);
  assert.match(GO, /id: "FWCV"[^\n]*href: "\/forwards\.html#s-rates"/);
  assert.match(GO, /id: "FXFA"[^\n]*href: "\/forwards\.html#s-fx"/);
});
