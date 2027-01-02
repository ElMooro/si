'use strict';
// Jobs breakdown page (jh-jobs.js on jobs.html), from justhodl-jobs-breakdown (BLS payrolls, pay, hours, household survey).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const J = require(path.join(R, 'jh-jobs.js'));
const PAGE = fs.readFileSync(path.join(R, 'jobs.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const n = 443;
const DOC = {
  newest: '2026-11', counts: { items: 3 },
  rows: [{ c: 'CES0000000001', n: 'Total nonfarm payrolls', lv: 0, leaf: false, m: '2026-11', v: 159500, m1: 64, m3: 22, y1: 600, y1p: 0.4, y1p_prev: 1.2, pct: 3, off_peak: 0, losing: false },
    { c: 'CES3000000001', n: 'Manufacturing', lv: 1, leaf: false, m: '2026-11', v: 12600, m1: -5, m3: -8, y1: -90, y1p: -0.7, y1p_prev: -0.6, pct: 20, off_peak: -3.4, losing: true },
    { c: 'CES6562100001', n: 'Ambulatory health care', lv: 2, leaf: true, m: '2026-11', v: 9300, m1: 30, m3: 28, y1: 330, y1p: 3.7, y1p_prev: 3.9, pct: 60, off_peak: 0, losing: false }],
  other: [{ c: 'LNS14000000', n: 'Unemployment rate', k: 'rate', m: '2026-11', v: 4.6, prev: 4.5, y1: 4.2, rise: 0.33, low12: 4.1 }, { c: 'CES0500000003', n: 'Average hourly pay, all private workers', k: 'pay', m: '2026-11', v: 37.1, prev: 37.0, y1: 35.8, yoy: 3.6, ann3: 3.2 }],
  breadth: Array.from({ length: 200 }, (_, i) => ['2010-' + '01', 40 + (i % 30), 50]).map((r, i) => { const y = 2010 + Math.floor(i / 12), m = 1 + i % 12; return [y + '-' + String(m).padStart(2, '0'), r[1], r[2]]; }),
  lines: { CES0000000001: ['1990-01', Array.from({ length: n }, (_, i) => 109000 + 120 * i)] },
  years: Array.from({ length: 86 }, (_, i) => ({ y: 1940 + i, jobs: i % 9 ? 2000 : -1500, b3: 60 })),
  revisions: [{ m: '2026-10', was: 119, now: 105, by: -14 }],
  test: { early: { from: '1991-01', to: '2007-12', on_n: 30, on_rec: 20, off_n: 150, off_rec: 8, on_sn: 30, on_fall: 30, off_sn: 170, off_fall: 25 }, late: { from: '2008-01', to: '2025-11', on_n: 40, on_rec: 10, off_n: 160, off_rec: 5, on_sn: 40, on_fall: 20, off_sn: 170, off_fall: 22 }, verdict: 'no edge', verdict_fall: 'no edge' },
};

test('tiles and the industry table: total payrolls first, revisions and records', () => {
  const t = J.tiles(DOC); assert.match(t, /\+64k/); assert.match(t, /4\.6%/); assert.match(t, /revised/);
  const h = J.itemsHtml(DOC);
  assert.ok(h.indexOf("data-jb-c='CES0000000001'") < h.indexOf("data-jb-c='CES3000000001'")); assert.match(h, /at a record/); assert.match(h, /class='dn'>-90k/);
});

test('history, breadth, pay table, years and the test', () => {
  const s = J.oneSvg(DOC, 'CES0000000001', '', 900); assert.match(s, /data-jb-line='yoy'/);
  assert.match(J.breadthSvg(DOC.breadth, 900), /data-jb-line='breadth'/);
  assert.equal((J.payHtml(DOC).match(/data-jb-o=/g) || []).length, 2);
  assert.equal((J.yearsSvg(DOC.years, 900).match(/data-jb-y=/g) || []).length, 86);
  const tt = J.testHtml(DOC); assert.match(tt, /Recessions: no edge/); assert.equal((tt.match(/data-jb-t=/g) || []).length, 2);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-jobs-breakdown">/);
  for (const id of ['s-items', 's-one', 's-breadth', 's-pay', 's-years', 's-test', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-jobs.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(PAGE, /cannot vouch/);
  assert.match(GO, /id: "JOBS"[^\n]*href: "\/jobs\.html"/);
});
