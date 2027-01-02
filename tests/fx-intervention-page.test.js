'use strict';
// Yen intervention page (jh-fx-intervention.js on fx-intervention.html), from justhodl-fx-intervention (Japan MOF record since 1991).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-fx-intervention.js'));
const PAGE = fs.readFileSync(path.join(R, 'fx-intervention.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const EP = (s, e, yen, bn, c3) => ({ start: s, end: e, yen, bn, days: 1, pair: 'x', chg: { before: 150, on_end: 149, '1w': -1, '1m': -2, '3m': c3, '6m': null }, worked: c3 == null ? null : (yen === 'bought' ? c3 < 0 : c3 > 0) });
const DOC = {
  today: '2026-12-30', rate: 152.31, rate_day: '2026-12-26', read: 'Japan last stepped in.',
  days: [{ d: '1991-05-13', bn: 13.9, yen: 'bought' }, { d: '2011-10-31', bn: 8072.2, yen: 'sold' }, { d: '2026-07-30', bn: 7975.6, yen: 'bought' }],
  episodes: [EP('1991-05-13', '1991-06-13', 'bought', 56.3, -2.1), EP('2011-10-31', '2011-11-04', 'sold', 8072.2, 1.5), EP('2026-07-30', '2026-07-30', 'bought', 7975.6, null)],
  years: [{ y: 1991, bought: 56.3, sold: 0, other: 13.9 }, { y: 2011, bought: 0, sold: 14292.9, other: 0 }, { y: 2026, bought: 14254.3, sold: 0, other: 0 }],
  test: { bought_early: { n: 30, worked: 18, share: 60, any_day: 48 }, bought_late: { n: 5, worked: 3, share: 60, any_day: 47 }, sold_early: { n: 40, worked: 20, share: 50, any_day: 52 }, sold_late: { n: 2, worked: 1, share: 50, any_day: 53 } },
  totals: { days: 3, episodes: 3, bought_bn: 7989.5, sold_bn: 8072.2 },
  line: Array.from({ length: 40 }, (_, i) => [String(1990 + i) + '-06-01', 100 + i]),
};
DOC.last = DOC.episodes[2];

test('tiles say the last intervention and the rate now', () => {
  const t = F.tiles(DOC);
  assert.match(t, /2026-07-30/); assert.match(t, /Buying yen, 7,976 bn yen/); assert.match(t, /152\.31/);
});

test('line, yearly bars and episodes newest first', () => {
  assert.equal((F.lineSvg(DOC, 800).match(/data-fi-day=/g) || []).length, 3);
  assert.equal((F.yearsSvg(DOC, 800).match(/data-fi-y=/g) || []).length, 3);
  const h = F.episodesHtml(DOC);
  assert.ok(h.indexOf("data-fi-ep='2026-07-30'") < h.indexOf("data-fi-ep='1991-05-13'"));
  assert.match(h, /not yet/); assert.match(h, /-2\.1%/);
});

test('the test table has both sides and periods', () => {
  const t = F.testHtml(DOC);
  assert.equal((t.match(/data-fi-t=/g) || []).length, 4); assert.match(t, /18 of 30 \(60%\)/); assert.match(t, /2009 on/);
});

test('the page and GO command are wired, with the credit line', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-fx-intervention">/);
  for (const id of ['s-line', 's-episodes', 's-years', 's-test', 's-method', 'fi-credit']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-fx-intervention.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(GO, /id: "JPINT"[^\n]*href: "\/fx-intervention\.html"/);
});
