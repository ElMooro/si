'use strict';
// Drought page (jh-drought.js on drought.html), from justhodl-drought-book (US Drought Monitor since 2000).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const D = require(path.join(R, 'jh-drought.js'));
const PAGE = fs.readFileSync(path.join(R, 'drought.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const row = (s, n, d1, extra) => Object.assign({ s, n, d0: d1 + 10, d1, d2: d1 / 2, d3: d1 / 4, d4: 0, dsci: d1 * 2, c4: 1.5, c52: -3.2, streak: 12, pct: 70 }, extra || {});
const DOC = {
  national: row('US', 'Lower 48 states', 32.4),
  states: [row('TX', 'Texas', 80), row('IA', 'Iowa', 0, { c52: 4 })],
  belts: [{ b: 'corn', name: 'Corn belt', states: ['IA', 'IL'], d1: 12.5, c52: -8.1, pct: 41 }, { b: 'cattle', name: 'Cattle states', states: ['TX'], d1: 40, c52: 2, pct: 88 }],
  tests: { corn: { early: { n: 4, avg3m: 9.1, up: 75, all_n: 60, all_avg3m: 1.2, all_up: 52 }, late: { n: 3, avg3m: -2.0, up: 33, all_n: 70, all_avg3m: 0.4, all_up: 50 }, verdict: 'no edge' } },
  years: [{ y: 2000, weeks: 52, avg_d1: 25, chg: null, peak_week: '2000-08-29', peak_d1: 36, peak_d3: 8, corn: 30, wheat: 20, cattle: 40 }, { y: 2001, weeks: 52, avg_d1: 20, chg: -5, peak_week: '2001-09-04', peak_d1: 30, peak_d3: 5, corn: 10, wheat: 12, cattle: 22 }],
  rules: { rise: 15 },
};

test('map: one tile per state of the lower 48, coloured by its share in drought', () => {
  assert.equal(D.TILES.length, 48);
  assert.equal(new Set(D.TILES.map(t => t[0])).size, 48);
  const s = D.mapSvg(DOC, 760);
  assert.equal((s.match(/data-dr-s=/g) || []).length, 48);
  assert.match(s, /Texas: 80%/); assert.ok(D.col(80) !== D.col(0) && D.col(null) === '#14161c');
});

test('tables: lower 48 first, states, belts, years newest first, test with verdict', () => {
  const st = D.statesHtml(DOC);
  assert.ok(st.indexOf("data-dr-s='US'") < st.indexOf("data-dr-s='TX'"));
  assert.match(D.beltsHtml(DOC), /Corn belt/); assert.match(D.beltsHtml(DOC), /drier than 41% of weeks/);
  const y = D.yearsHtml(DOC); assert.ok(y.indexOf('2001') < y.indexOf('2000'));
  const t = D.testHtml(DOC); assert.match(t, /2000 to 2012/); assert.match(t, /\+9\.1%/); assert.match(t, /no edge/);
});

test('weekly lines, level and change on a year', () => {
  const w = []; const v = [];
  for (let i = 0; i < 120; i++) { w.push('2000-01-' + String(i).padStart(3, '0')); v.push(i % 30); }
  assert.equal((D.linesSvg(w, [{ v, c: '#f00' }], 800, 'level').match(/<path/g) || []).length, 1);
  assert.match(D.linesSvg(w, [{ v, c: '#f00' }], 800, 'yoy'), /stroke='#59606e'/);
  assert.match(D.linesSvg(w.slice(0, 10), [{ v, c: '#f00' }], 800, 'level'), /Too few/);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-drought-book">/);
  for (const id of ['s-map', 's-history', 's-belts', 's-one', 's-states', 's-years', 's-test', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-drought.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(GO, /id: "DROUGHT"[^\n]*href: "\/drought\.html"/);
});
