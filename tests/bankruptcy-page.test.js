'use strict';
// Bankruptcy monitor page (jh-bankruptcy.js on bankruptcy.html), from justhodl-bankruptcy-monitor (SEC form 8-K Item 1.03).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const K = require(path.join(R, 'jh-bankruptcy.js'));
const PAGE = fs.readFileSync(path.join(R, 'bankruptcy.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const months = [];
for (let y = 2004; y <= 2026; y++) for (let m = 1; m <= 12; m++) { if (y === 2004 && m < 9) continue; months.push({ m: y + '-' + String(m).padStart(2, '0'), n: 3 + (m % 4), s12: months.length >= 11 ? 50 : null, yoy: months.length >= 23 ? 7 : null }); }
const DOC = {
  newest: '2026-12-28', counts: { cases: 1924, filings: 3418 }, months,
  sectors: [{ sec: 'Biotech and drugs', n: 11, prev: 9 }, { sec: 'Retail and restaurants', n: 8, prev: 2 }, { sec: 'Technology', n: 3, prev: 8 }],
  recent: [{ d: '2026-12-28', n: 'CID Holdco, Inc.', t: 'DAIC', sec: 'Technology', st: 'NV', adsh: '0001213900-26-132781', cik: '2033770' }, { d: '2026-12-23', n: 'Amaze <b>Holdings</b>', t: 'AMZE', sec: 'Retail and restaurants', st: 'CA', adsh: '0001493152-26-057943', cik: '1880343' }],
  years: Array.from({ length: 23 }, (_, i) => ({ y: 2004 + i, n: i === 5 ? 210 : 60 })),
  test: { early: { from: '2006-12', to: '2014-12', on: 17, on_hit: 29, off: 80, off_hit: 34 }, late: { from: '2015-01', to: '2025-12', on: 53, on_hit: 2, off: 79, off_hit: 33 }, verdict: 'no edge' },
};

test('tiles and the newest cases, names escaped, links to the SEC filing', () => {
  const t = K.tiles(DOC); assert.match(t, /\+7%/); assert.match(t, /2009/); assert.match(t, /1924/);
  const h = K.recentHtml(DOC);
  assert.equal((h.match(/data-bk-c=/g) || []).length, 2); assert.ok(!h.includes('<b>Holdings')); assert.match(h, /edgar\/data\/2033770\/000121390026132781\//); assert.match(h, /Dec 28, 2026/);
});

test('months with the 12-month line, industries, years and the test', () => {
  const m = K.monthsSvg(DOC.months, 900); assert.equal((m.match(/data-bk-m=/g) || []).length, DOC.months.length); assert.match(m, /data-bk-line='s12'/);
  assert.equal((K.sectorsHtml(DOC).match(/data-bk-s=/g) || []).length, 3);
  assert.equal((K.yearsSvg(DOC.years, 900).match(/data-bk-y=/g) || []).length, 23);
  const tt = K.testHtml(DOC); assert.match(tt, /No edge/); assert.equal((tt.match(/data-bk-t=/g) || []).length, 2);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-bankruptcy-monitor">/);
  for (const id of ['s-recent', 's-months', 's-sectors', 's-years', 's-test', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-bankruptcy.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(PAGE, /EDGAR full-text search/);
  assert.match(GO, /id: "BKRP"[^\n]*href: "\/bankruptcy\.html"/);
});
