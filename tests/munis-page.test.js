'use strict';
// Munis (jh-munis.js on munis.html), from justhodl-muni-book (iShares National Muni Bond fund holdings, Treasuries via FRED).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const M = require(path.join(R, 'jh-munis.js'));
const PAGE = fs.readFileSync(path.join(R, 'munis.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const hist = [];
for (let i = 0; i < 40; i++) { const y = 2024 + Math.floor(i / 12), m = (i % 12) + 1; hist.push([y + '-' + String(m).padStart(2, '0') + '-28', 8000, 3.2, 2.6, 2.9, 3.1 + i * 0.01, 3.8, 4.2, 70 + (i % 5), 90, 160]); }
const DOC = { bonds: 8020, as_of: '2026-12-28', generated_at: '2026-12-30T14:00:00+00:00', read: 'x',
  curve: [[1, 2.6, 900, 1e9, 4.39, 3.9], [3, 2.7, 900, 1e9, 4.56, 3.8], [5, 2.85, 900, 1e9, 4.81, 3.85], [7, 3.0, 900, 1e9, 5.07, 4.0], [10, 3.2, 900, 1e9, 5.41, null], [15, 3.7, 900, 1e9, 6.25, null], [20, 4.0, 900, 1e9, 6.76, null], [30, 4.3, 900, 1e9, 7.26, 4.7]],
  ratios: { '2': 68.0, '5': 74.0, '10': 75.0, '30': 91.5 }, history: hist,
  states: [['CA', 1200, 18.2, 3.1, 11.0, 3.0, -15, 'California'], ['NY', 1100, 16.0, 3.3, 12.0, 3.3, 12, 'New York']],
  sectors: [['Various Purpose', 2000, 25.0, 3.0, 9.0, 3.1, -5]], coverage: { first_month: '2007-10' } };

test('tiles, curve chart and curve table', () => {
  const t = M.tiles(DOC);
  assert.match(t, /3\.20%/); assert.match(t, /5\.41%/); assert.match(t, /75%/); assert.match(t, /92%|91%/); assert.match(t, /160 bp/);
  const s = M.curveSvg(DOC, 900);
  for (const k of ['muni', 'taxable-equivalent', 'Treasury']) assert.match(s, new RegExp("data-mu-line='" + k + "'"));
  assert.equal((s.match(/data-mu-pt='10'/g) || []).length, 2);
  assert.match(M.curveTable(DOC), /<td>91%<\/td>/);
});

test('history lines, ratio lines and years newest first with the change on a year', () => {
  const h = M.histSvg(DOC, [[3, '#0f0', '1-year'], [5, '#00f', '10-year']], 1000, '%');
  assert.match(h, /data-mu-hist='5'/);
  assert.equal((h.match(/data-mu-m=/g) || []).length, 40);
  const y = M.yearsHtml(DOC);
  assert.ok(y.indexOf('2027-04-28') < y.indexOf('2024-12-28'));
  assert.match(y, /\+0\.12/);
});

test('states lead with the largest and show the gap in basis points', () => {
  const s = M.groupsHtml(DOC.states, 'states');
  assert.ok(s.indexOf('California') < s.indexOf('New York'));
  assert.match(s, /-15 bp/); assert.match(s, /\+12 bp/);
});

test('the page and GO commands are wired', () => {
  for (const id of ['s-curve', 's-history', 's-ratio', 's-years', 's-states', 's-sectors', 'mu-tip']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /jh-primary-engine" content="justhodl-muni-book"/);
  for (const id of ['MUNI', 'MUNS']) assert.ok(GO.includes('id: "' + id + '"'), id);
});
