'use strict';
// Beige Book (jh-beige-book.js on beige-book.html), from justhodl-beige-book (Minneapolis Fed archive, JustHodl's own word lists).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const B = require(path.join(R, 'jh-beige-book.js'));
const PAGE = fs.readFileSync(path.join(R, 'beige-book.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const DOC = {
  latest: { m: '2026-11', label: 'November 2026', tone: 12.3, pct: 18, chg_1y: -9.4, recession: 7, uncertain: 31 },
  topics: [['labor', 'Jobs and wages'], ['prices', 'Prices']],
  districts: [['bo', 'Boston', 20.5, 3.1, -4.2, 40, { labor: 10, prices: 30 }], ['ny', 'New York', -8.0, -6.0, -15.0, 5, { labor: -20, prices: 12 }]],
  test: { early: { from: '1971-05', to: '2005-12', low_reports: 50, recession_after_low: 40, recession_after_other: 12, spx6_after_low: 6.1, spx6_up_after_low: 70, spx6_after_other: 4.0, spx6_up_after_other: 66 },
          late: { from: '2006-01', to: '2026-11', low_reports: 30, recession_after_low: 33, recession_after_other: 5, spx6_after_low: 8.0, spx6_up_after_low: 72, spx6_after_other: 4.4, spx6_up_after_other: 70 },
          warns_of_recession: true, low_beats_for_stocks: true },
};

test('tiles: newest report, tone with its rank, change on a year, recession words, warmest and coolest district', () => {
  const t = B.tiles(DOC);
  assert.match(t, /November 2026/); assert.match(t, /\+12\.3/); assert.match(t, /18th pct since 1970/); assert.equal(B.ord(53), "53rd"); assert.equal(B.ord(11), "11th"); assert.equal(B.ord(21.4), "21st"); assert.match(t, /-9\.4/);
  assert.match(t, />7</); assert.match(t, /Boston <small>\+20\.5/); assert.match(t, /New York <small>-8\.0/);
});

test('districts heat table and the tested record', () => {
  const h = B.districtsHtml(DOC);
  assert.match(h, /data-bb-d='bo'/); assert.match(h, /Jobs and wages/); assert.match(h, /rgba\(255,92,108/); assert.match(h, /5th pct/);
  const t = B.testHtml(DOC);
  assert.match(t, /Rule set: 1970 to 2005/); assert.match(t, /40%/); assert.match(t, /came before more recessions in both periods/);
});

test('line with recession bands, and the change-on-a-year bars', () => {
  const pts = [['2007-01', 30], ['2008-06', -20], ['2009-09', -10], ['2010-01', 15]];
  const s = B.lineSvg(pts, ['2007-12', '2008-01', '2009-06'], { zero: true });
  assert.equal((s.match(/data-bb-pt=/g) || []).length, 4); assert.equal((s.match(/data-bb-rec=/g) || []).length, 2);
  assert.equal((B.lineSvg(pts, [], { zero: true, bars: true }).match(/data-bb-bar=/g) || []).length, 4);
  assert.match(B.lineSvg([['2007-01', null]], [], {}), /Too few/);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-beige-book">/);
  for (const id of ['s-history', 's-districts', 's-topics', 's-test', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /not republished/);
  assert.ok(PAGE.indexOf('jh-beige-book.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(GO, /id: "BEIGE"[^\n]*href: "\/beige-book\.html"/);
});
