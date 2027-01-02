'use strict';
// fallen-giants.html + jh-fallen-giants.js: order, blanks, filters, arithmetic and pictures, on made-up companies.
// Khalid, 2027-01-01: "you should be able to sort them based on each meteics".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const J = require('../jh-fallen-giants.js');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'fallen-giants.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-fallen-giants.js'), 'utf8');
const BUILD = fs.readFileSync(path.join(R, 'aws/lambdas/justhodl-fallen-giants/source/fg_build.py'), 'utf8');
const row = (t, o) => Object.assign({ t, name: t + ' Inc.', sector: 'Industrials', industry: 'Tools', cap: 1e9, px: 10, dn: -10, up_low: 50, hi: 20, hi_d: '2021-01-04', low: 1, low_d: '2009-03-09', sq: 0, dq: 0, db: 0, ma_gap: 5 }, o);
const SP = row(J.SPX, { cap: 7e13, dn: -7, up_low: 164000 });
const ROWS = [SP, row('AAA', { cap: 9e11, dn: -20, pe: 30, sq: 1, sq_d: '2026-12-31' }), row('BBB', { cap: 5e11, dn: -60, ma_gap: -12, ma_d: '2026-10-02', db: 1, db_d: '2026-12-04' }), row('CCC', { cap: 1e11, dn: -35, pe: 8, sq: 3, sq_d: '2026-12-24' }), row('DDD', { cap: 2e10, dn: -5, pe: 15 })];

test('the page holds every element the script fills, loads a fresh script and names no private store', () => {
  for (const m of JS.matchAll(/(?:\$|chips)\("(fg-[a-z]+)"/g)) assert.ok(PAGE.includes('id="' + m[1] + '"') || JS.includes("id='" + m[1] + "'"), m[1]);
  assert.match(PAGE, /html,body\{background:#000!important\}/); assert.match(PAGE, /data-jh-own-order/); assert.match(PAGE, /jh-reskin-skip/); assert.match(PAGE, /\/jh-fallen-giants\.js\?v=/);
  assert.doesNotMatch(PAGE + JS, /fallen-giants-bank|explosive-bank|sharadar-bank/);
  assert.deepEqual([...PAGE.matchAll(/data-jh-sec="(\d+)"/g)].map((x) => +x[1]), [1, 2, 3, 4, 5, 6, 7]);
});

test('every figure of every group exists in the engine, has words, and can be sorted by', () => {
  const cols = [...BUILD.match(/COLS = \[([\s\S]*?)\]/)[1].matchAll(/"(\w+)"/g)].map((m) => m[1]);
  const keys = J.GROUPS.flatMap((g) => g[2].split(' '));
  for (const k of keys) { assert.ok(cols.includes(k), k); assert.ok(J.M[k] && J.M[k][3].length > 8, k); }
  for (const k of Object.keys(J.M)) assert.ok(keys.includes(k), k + ' is shown nowhere');
  for (const k of ['cap', 'pe', 'peg', 'ps', 'ord', 'sy', 'eg', 'dn', 'up_low', 'sq', 'db', 'ma_gap']) assert.ok(J.GROUPS[0][2].split(' ').includes(k), k);      // all he named, on the first view
});

test('sorting: blanks last both ways, a live squeeze before an old break, filters and the largest first', () => {
  const t = (k, low) => J.order(J.pick(ROWS, 0), k, low).map((r) => r.t).join('');
  assert.equal(t('dn', true), 'BBBCCCAAADDD'); assert.equal(t('pe', true), 'CCCDDDAAABBB'); assert.equal(t('pe', false), 'AAADDDCCCBBB'); assert.equal(t('sq', false).slice(0, 6), 'AAACCC');
  assert.deepEqual(J.pick(ROWS, 2).map((r) => r.t), ['AAA', 'BBB']); assert.deepEqual(J.pick(ROWS, 0, 'ma').map((r) => r.t), ['BBB']); assert.deepEqual(J.pick(ROWS, 0, 'two').map((r) => r.t), ['BBB']);
  assert.ok(!J.pick(ROWS, 0).some((r) => r.t === J.SPX)); assert.deepEqual(J.pick(ROWS, 2, '', 'ddd').map((r) => r.t), ['DDD']);                                       // a search looks at every company
});

test('a blank says why, an order figure says what it is, and states say since when', () => {
  assert.match(J.cell(ROWS[2], 'pe', 'It lost money over the last four quarters'), /data-w='It lost money/); assert.match(J.cell(SP, 'ord'), /Not counted for the index/);
  assert.match(J.cell(row('X', { ord: 12, ord_k: 'backlog', ord_d: '2026-09-30' }), 'ord'), /\+12\.0%.*backlog, Sep 2026/); assert.match(J.cell(row('X', { ord: -4, ord_k: 'bookings part', ord_d: '2026-09-30' }), 'ord'), /−4\.0%.*bookings, one business/);
  assert.match(J.cell(ROWS[1], 'sq'), /In a squeeze.*since Dec 31, 2026/); assert.match(J.cell(ROWS[2], 'db'), /Forming/); assert.match(J.cell(SP, 'up_low'), /1,641 times/);
});

test('the average, the bands and the change on a year', () => {
  const c = Array.from({ length: 300 }, (_, i) => i + 1), m = J.sma(c, 250); assert.equal(m[248], null); assert.equal(m[249], 125.5); assert.equal(m[299], 175.5);
  const b = J.bands([...Array(19).fill(10), 12], 20)[19]; assert.ok(Math.abs((b[0] + b[1]) / 2 - 10.1) < 1e-9);
  const w = Array.from({ length: 120 }, (_, i) => new Date(Date.UTC(2024, 0, 5) + i * 7 * 864e5).toISOString().slice(0, 10)), y = J.yoy(w, w.map((_, i) => 100 * Math.pow(1.01, i)));
  assert.equal(y[40], null); assert.ok(Math.abs(y[100] - 100 * (Math.pow(1.01, 52) - 1)) < 3);
});

test('pictures: nothing stands over the newest point, and no figure is undefined', () => {
  const w = Array.from({ length: 200 }, (_, i) => new Date(Date.UTC(2023, 0, 6) + i * 7 * 864e5).toISOString().slice(0, 10)), v = w.map((_, i) => 50 + 20 * Math.sin(i / 9));
  for (const W of [360, 1300]) for (const log of [true, false]) {
    const c = J.chart({ W, H: 300, w, lines: [{ v, color: '#fff' }], log, marks: [{ d: w[199], color: '#f00', text: 'x' }], fmt: (x) => x.toFixed(0), label: 'l' });
    assert.doesNotMatch(c.svg, /undefined|NaN|Infinity/); assert.ok(Math.max(...c.x) <= W - 74 + .01, 'the newest figure stands in the margin'); assert.match(c.svg, /d='M[\d.]+ 8h10l-5 8z'/);   // marks in the strip above the plot, which starts at 30
  }
  const f = J.falls([SP, ...J.order(J.pick(ROWS, 0), 'dn', true)], 900); assert.match(f, /data-falls='5'/); assert.ok(f.indexOf('S&amp;P 500') < f.indexOf('BBB')); assert.doesNotMatch(f, /undefined|NaN/);
  assert.match(J.say(J.pick(ROWS, 0), SP, 0), /BBB Inc\.<\/b> \(BBB, −60%\) fell the most/);
});
