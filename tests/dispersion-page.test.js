'use strict';
// Dispersion and correlation monitor page (jh-dispersion.js on dispersion.html), from justhodl-dispersion (statistics from the Sharadar bank).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const W = require(path.join(R, 'jh-dispersion.js'));
const PAGE = fs.readFileSync(path.join(R, 'dispersion.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const rows = Array.from({ length: 3000 }, (_, i) => { const y = 1998 + Math.floor(i / 250), d = i % 250; return [y + '-' + String(1 + Math.floor(d / 21)).padStart(2, '0') + '-' + String(1 + d % 21).padStart(2, '0'), 480, 0.2 + 0.1 * Math.sin(i / 90), 7 + Math.cos(i / 70), 1.1, 0.05]; });
const DOC = {
  now: { day: '2026-12-30', n: 496, corr: 0.214, disp21: 8.33, disp1: 1.17, corr_pct: 33, disp_pct: 64 }, rows,
  years: [['2024', 0.198, 7.4], ['2025', 0.255, 8.21], ['2026', 0.124, 10.43]],
  test: { corr: { early: { n_hi: 60, fall_hi: 28, fall_rest: 17, ret_hi: 2.49, ret_rest: 0.19 }, late: { n_hi: 40, fall_hi: 8, fall_rest: 14, ret_hi: 9.67, ret_rest: 5.15 }, verdict: 'no edge' },
    disp21: { early: { n_hi: 14, fall_hi: 43, fall_rest: 20, ret_hi: 4.46, ret_rest: 0.94 }, late: { n_hi: 9, fall_hi: 0, fall_rest: 13, ret_hi: 12.53, ret_rest: 5.79 }, verdict: 'no edge' } },
};

test('tiles, both lines and the years, newest first', () => {
  const t = W.tiles(DOC); assert.match(t, /0\.21/); assert.match(t, /rank 33/);
  assert.match(W.lineSvg(DOC.rows, 'corr', 900, { lo: 0 }), /data-dp-line='corr'/);
  assert.match(W.lineSvg(DOC.rows, 'disp21', 900, { lo: 0, pct: 1 }), /data-dp-line='disp21'/);
  const y = W.yearsHtml(DOC); assert.ok(y.indexOf("data-dp-y='2026'") < y.indexOf("data-dp-y='2024'")); assert.match(y, /-0\.13/);
});

test('the test says plainly what held', () => {
  const h = W.testHtml(DOC); assert.equal((h.match(/data-dp-t=/g) || []).length, 4); assert.match(h, /No edge as a warning/); assert.match(h, /did better over the next 6 months/);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-dispersion">/);
  for (const id of ['s-corr', 's-disp', 's-years', 's-test', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-dispersion.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(PAGE, /personal use/);
  assert.match(GO, /id: "DISP"[^\n]*href: "\/dispersion\.html"/);
  assert.match(GO, /id: "FXSTY"[^\n]*href: "\/fx-value\.html#s-styles"/);
});
