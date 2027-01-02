'use strict';
// US recession odds page (jh-recession-odds.js on recession-odds.html), from justhodl-recession-odds (FRED).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const W = require(path.join(R, 'jh-recession-odds.js'));
const PAGE = fs.readFileSync(path.join(R, 'recession-odds.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const rows = Array.from({ length: 800 }, (_, i) => { const y = 1960 + Math.floor(i / 12), m = 1 + i % 12; return [y + '-' + String(m).padStart(2, '0'), 1.5 * Math.sin(i / 40), 0.3 + 0.3 * Math.sin(i / 50), 30 + 25 * Math.sin(i / 40), i > 180 ? 25 : null, 0]; });
const DOC = { rows, now: { month: '2026-11', spread: 0.4, sahm: 0.2, nyfed: 26, own: 18 },
  recessions: [['1969-12', '1970-11'], ['2020-03', '2020-04']], leads: [{ start: '1969-12', end: '1970-11', nyfed: 10, own: null, sahm: -2 }, { start: '2020-03', end: '2020-04', nyfed: 7, own: 2, sahm: null }],
  score: { nyfed: { early: { months: 300, brier: 0.11, brier_base: 0.14, skill: 21, warned: 40, false: 20 }, late: { months: 300, brier: 0.12, brier_base: 0.1, skill: -20, warned: 10, false: 30 } } } };

test('tiles, both lines with recessions shaded, leads newest first and scores', () => {
  assert.match(W.tiles(DOC), /26%/);
  const o = W.oddsSvg(DOC, 900); assert.equal((o.match(/data-ro-line=/g) || []).length, 2); assert.equal((o.match(/data-ro-rec=/g) || []).length, 2);
  assert.match(W.inputsSvg(DOC, 900), /data-ro-line='sahm'/);
  const l = W.leadsHtml(DOC); assert.ok(l.indexOf("2020-03") < l.indexOf("1969-12")); assert.match(l, /not fitted yet/); assert.match(l, /2 months after/);
  const s = W.scoreHtml(DOC); assert.equal((s.match(/data-ro-s=/g) || []).length, 2); assert.match(s, /-20/);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-recession-odds">/);
  for (const id of ['s-odds', 's-inputs', 's-leads', 's-score', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-recession-odds.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(GO, /id: "RECP"[^\n]*href: "\/recession-odds\.html"/);
});
