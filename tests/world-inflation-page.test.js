'use strict';
// World inflation and real rates page (jh-world-inflation.js on world-inflation.html), from justhodl-world-inflation (BIS figures).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const W = require(path.join(R, 'jh-world-inflation.js'));
const PAGE = fs.readFileSync(path.join(R, 'world-inflation.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const row = (a, n, cpi, rate, extra) => Object.assign({ a, n, m: '2026-11', cpi, cpi_3m: cpi - 0.3, cpi_1y: cpi - 1, avg: 2.5, pct: 80, rate, rate_1y: rate, real: rate == null ? null : +(rate - cpi).toFixed(2), real_1y: 1, fx12: -2, euro: false, rising: true }, extra || {});
const DOC = {
  newest: '2026-11', counts: { areas: 4 },
  rows: [row('US', 'United States', 3.68, 3.875), row('XM', 'Euro area', 3.65, 2.5), row('TR', 'Türkiye', 30.08, 36), row('DE', 'Germany', 2.61, 2.5, { euro: true })],
  lines: { US: { cpi: ['2020-01', Array.from({ length: 83 }, (_, i) => 2 + i / 40)], rate: ['2020-01', Array.from({ length: 83 }, () => 4)], real: ['2020-01', Array.from({ length: 83 }, (_, i) => 2 - i / 40)] } },
  years: Array.from({ length: 67 }, (_, i) => ({ y: 1960 + i, n: 40, mid: 3 + (i % 5), hot: 20, neg_real: 40 })),
  test: { early: { from: '1996-01', to: '2008-12', n: 156, areas: 33, high: -3, low: 0.03, gap: -3.03, high_beat: 42 }, late: { from: '2009-01', to: '2025-11', n: 203, areas: 38, high: -2.53, low: -2.81, gap: 0.28, high_beat: 49 }, verdict: 'no edge' },
};

test('tiles and the country table: US first, real rates signed', () => {
  const t = W.tiles(DOC); assert.match(t, /3\.7%/); assert.match(t, /\+0\.2/);
  const h = W.countriesHtml(DOC);
  assert.ok(h.indexOf("data-wc-a='US'") < h.indexOf("data-wc-a='XM'") && h.indexOf("data-wc-a='XM'") < h.indexOf("data-wc-a='TR'"));
  assert.match(h, /class='dn'>30\.1%/); assert.match(h, /class='up'>\+5\.9/);
});

test('lines, real-rate bars (euro members once), years since 1960 and the test', () => {
  assert.equal(W.unpack(['2026-01', [1, null, 3]]).length, 2);
  const s = W.lineSvg(W.oneSeries(DOC, 'US', ''), 900, {}); assert.equal((s.match(/data-wc-line=/g) || []).length, 3);
  const r = W.realHtml(DOC); assert.equal((r.match(/data-wc-r=/g) || []).length, 3); assert.ok(r.indexOf("data-wc-r='TR'") < r.indexOf("data-wc-r='XM'"));
  assert.equal((W.yearsSvg(DOC.years, 900).match(/data-wc-y=/g) || []).length, 67);
  const tt = W.testHtml(DOC); assert.match(tt, /No edge/); assert.equal((tt.match(/data-wc-t=/g) || []).length, 2);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-world-inflation">/);
  for (const id of ['s-countries', 's-one', 's-real', 's-years', 's-test', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-world-inflation.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(PAGE, /Bank for International Settlements \(BIS\)/);
  assert.match(GO, /id: "WCPI"[^\n]*href: "\/world-inflation\.html"/);
});
