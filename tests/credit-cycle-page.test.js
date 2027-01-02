'use strict';
// Credit cycle page (jh-credit-cycle.js on credit-cycle.html), from justhodl-credit-cycle (BIS credit gaps, debt service, house prices).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const C = require(path.join(R, 'jh-credit-cycle.js'));
const PAGE = fs.readFileSync(path.join(R, 'credit-cycle.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const DOC = {
  newest: '2026-Q2', counts: { countries: 3, warn: 1, build: 1 },
  rows: [{ a: 'US', n: 'United States', q: '2026-Q2', gap: 3.2, zone: 'build', gap_c4: -1.1, warn_q: 0, gap_max: 12.4, gap_max_q: '2008-Q1', ratio: 150.1, dsr: 14.6, dsr_avg: 15.9, dsr_dev: -1.3, house_yoy: 1.2, house_dd: -4.1, credit_h: 68.2, credit_n: 76.1 },
         { a: 'TH', n: 'Thailand', q: '2026-Q2', gap: 11.5, zone: 'warn', gap_c4: 2, warn_q: 5, gap_max: 30, gap_max_q: '1997-Q2', ratio: 180, dsr: 20, dsr_avg: 17, dsr_dev: 3, house_yoy: -2, house_dd: -10 },
         { a: 'JP', n: 'Japan', q: '2026-Q2', gap: -8, zone: 'calm' }],
  hist: { US: { gap: ['2000-Q1', [1, 2, null, 4, 5, 6, 7, 8, 9, 10, 11]], dsr: ['2000-Q1', [15, 15.2, 15.3, 15.1, 14.9, 14.6, 14, 14, 14, 14.5, 14.6]], house_yoy: ['2000-Q1', [3, 2, 1, 0, 1, 1.2, 2, 3, 4, 5, 6]], ratio: ['2000-Q1', [140, 142, 144, 146, 148, 150]], trend: ['2000-Q1', [139, 140, 141, 142, 143, 144]] } },
  years: { US: { 2000: 1, 2001: 5 }, TH: { 2000: 20, 2001: 15 } },
  test: { slump_early: { n_warn: 300, share_warn: 45, share_all: 25, countries: 12 }, slump_late: { n_warn: 400, share_warn: 40, share_all: 20, countries: 20 }, crunch_early: { n_warn: 300, share_warn: 50, share_all: 30, countries: 12 }, crunch_late: { n_warn: 400, share_warn: 55, share_all: 33, countries: 20 } },
  episodes: [{ a: 'TH', q: '2024-Q1', gap: 10.5, peak: 11.9, slump: null, crunch: null, house_low: null }, { a: 'US', q: '2005-Q1', gap: 10.2, peak: 12.4, slump: true, crunch: true, house_low: -30.1 }],
};

test('tiles and the country table, US first', () => {
  const t = C.tiles(DOC);
  assert.match(t, /\+3\.2 pts/); assert.match(t, /1 of 3/); assert.match(t, /Thailand/);
  const h = C.rowsHtml(DOC);
  assert.ok(h.indexOf("data-cc-a='US'") < h.indexOf("data-cc-a='TH'")); assert.match(h, /Above 10: warning/); assert.match(h, /class='dn'>\+11\.5/);
});

test('history chart in every mode, with the warning lines', () => {
  const g = C.chartSvg(DOC, 'US', 'gap', 800);
  assert.match(g, /data-cc-line='gap'/); assert.match(g, /10: Basel warning/);
  assert.match(C.chartSvg(DOC, 'US', 'chg', 800), /change on a year/);
  assert.match(C.chartSvg(DOC, 'US', 'ratio', 800), /data-cc-line='trend'/);
  assert.match(C.chartSvg(DOC, 'ZZ', 'gap', 800), /No BIS history/);
  assert.equal(C.unpack(DOC.hist.US.gap).length, 10);
});

test('heat grid, test and episodes', () => {
  assert.equal((C.heatHtml(DOC).match(/data-cc-hy=/g) || []).length, 2);
  const t = C.testHtml(DOC); assert.equal((t.match(/data-cc-t=/g) || []).length, 4); assert.match(t, /45%/);
  const e = C.episodesHtml(DOC); assert.match(e, /not yet known/); assert.match(e, /-30\.1/);
});

test('the page and GO command are wired, with the BIS credit', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-credit-cycle">/);
  for (const id of ['s-countries', 's-one', 's-heat', 's-test', 's-episodes', 's-method', 'cc-credit']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-credit-cycle.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(GO, /id: "CRDGAP"[^\n]*href: "\/credit-cycle\.html"/);
});
