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

const rows = Array.from({ length: 3000 }, (_, i) => { const y = 1998 + Math.floor(i / 250), d = i % 250; return [y + '-' + String(1 + Math.floor(d / 21)).padStart(2, '0') + '-' + String(1 + d % 21).padStart(2, '0'), 480, 0.2 + 0.1 * Math.sin(i / 90), 7 + Math.cos(i / 70), 1.1, 0.05, 0.5 + 0.2 * Math.sin(i / 60), 20 + 5 * Math.cos(i / 80)]; });
const DOC = {
  now: { day: '2026-12-30', n: 496, corr: 0.214, disp21: 8.33, disp1: 1.17, corr_pct: 33, disp_pct: 64, illiq: 0.42, hl: 18.5, illiq_x: 0.95, hl_x: 0.9, illiq_pct: 20, hl_pct: 30 }, rows,
  years: [['2024', 0.198, 7.4, 0.5, 20], ['2025', 0.255, 8.21, 0.4, 19], ['2026', 0.124, 10.43, 0.42, 18.5]],
  test: { corr: { early: { n_hi: 60, fall_hi: 28, fall_rest: 17, ret_hi: 2.49, ret_rest: 0.19 }, late: { n_hi: 40, fall_hi: 8, fall_rest: 14, ret_hi: 9.67, ret_rest: 5.15 }, verdict: 'no edge' },
    disp21: { early: { n_hi: 14, fall_hi: 43, fall_rest: 20, ret_hi: 4.46, ret_rest: 0.94 }, late: { n_hi: 9, fall_hi: 0, fall_rest: 13, ret_hi: 12.53, ret_rest: 5.79 }, verdict: 'no edge' },
    illiq: { early: { n_hi: 30, fall_hi: 40, fall_rest: 15, ret_hi: 1, ret_rest: 2 }, late: { n_hi: 20, fall_hi: 25, fall_rest: 10, ret_hi: 3, ret_rest: 6 }, verdict: 'warned in both periods' } },
};

test('tiles, both lines and the years, newest first', () => {
  const t = W.tiles(DOC); assert.match(t, /0\.21/); assert.match(t, /rank 33/); assert.match(t, /0\.42 bp/); assert.match(t, /0\.95x its past year/);
  assert.match(W.lineSvg(DOC.rows, 'illiq', 900, { lo: 0, unit: ' bp' }), /data-dp-line='illiq'/);
  const ND = { months: Array.from({ length: 60 }, (_, i) => ['20' + String(10 + Math.floor(i / 12)) + '-' + String(1 + i % 12).padStart(2, '0'), 1 + i / 20, 1 - i / 200]), periods: { early: { night: 8, day: -2, all: 6 }, late: { night: 9, day: 3, all: 12 } }, verdict: 'nights beat days in both periods', tom: { early: { tom_avg: 0.12, other_avg: 0.02, share_of_gain: 60, share_of_days: 19 }, late: { tom_avg: 0.09, other_avg: 0.04, share_of_gain: 35, share_of_days: 19 } }, tom_verdict: 'turn of the month beat other days in both periods' };
  assert.equal((W.nightSvg(ND, 900).match(/data-dp-nd=/g) || []).length, 2);
  assert.match(W.nightHtml(Object.assign({}, DOC, { night_day: ND })), /nights beat days in both periods/);
  assert.equal((W.nightHtml(Object.assign({}, DOC, { night_day: ND })).match(/data-dp-tom=/g) || []).length, 3);
  assert.match(W.lineSvg(DOC.rows, 'corr', 900, { lo: 0 }), /data-dp-line='corr'/);
  assert.match(W.lineSvg(DOC.rows, 'disp21', 900, { lo: 0, pct: 1 }), /data-dp-line='disp21'/);
  const y = W.yearsHtml(DOC); assert.ok(y.indexOf("data-dp-y='2026'") < y.indexOf("data-dp-y='2024'")); assert.match(y, /-0\.13/);
});

test('the test says plainly what held', () => {
  const h = W.testHtml(DOC); assert.equal((h.match(/data-dp-t=/g) || []).length, 6); assert.match(h, /warned of falls in both periods \(40% against 15%/); assert.match(h, /No edge as a warning/); assert.match(h, /did better over the next 6 months/);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-dispersion">/);
  for (const id of ['s-corr', 's-disp', 's-liq', 's-night', 's-years', 's-test', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-dispersion.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(PAGE, /personal use/);
  assert.match(GO, /id: "DISP"[^\n]*href: "\/dispersion\.html"/);
  assert.match(GO, /id: "FXSTY"[^\n]*href: "\/fx-value\.html#s-styles"/);
});
