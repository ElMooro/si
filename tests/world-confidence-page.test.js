'use strict';
// World confidence monitor page (jh-world-confidence.js on world-confidence.html), from justhodl-world-confidence (OECD confidence).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const W = require(path.join(R, 'jh-world-confidence.js'));
const PAGE = fs.readFileSync(path.join(R, 'world-confidence.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const side = (pct, v) => ({ m: '2026-11', v, pct, c3: -0.2, c12: 0.5, pct_1y: pct + 5, low: 10, high: 120 });
const DOC = {
  newest: '2026-11', counts: { countries: 3, consumer: 3, business: 2 },
  rows: [{ c: 'USA', n: 'United States', cons: side(2, 55.4), bus: side(69, 10.8), gap: 67, stock12: 7.1 }, { c: 'MEX', n: 'Mexico', cons: side(86, 45), bus: side(23, 96), gap: -63, stock12: 10.2 }, { c: 'IDN', n: 'Indonesia', cons: side(73, 19.9), bus: null, gap: null, stock12: -40.4 }],
  world: Array.from({ length: 300 }, (_, i) => { const y = 2001 + Math.floor(i / 12), m = 1 + i % 12; return [y + '-' + String(m).padStart(2, '0'), 30 + (i % 40), 50, 20 + (i % 30)]; }),
  lines: { USA: { cons: ['2001-01', Array.from({ length: 311 }, (_, i) => 80 + Math.sin(i / 9) * 20)], bus: ['2001-01', Array.from({ length: 311 }, (_, i) => Math.cos(i / 7) * 20)] } },
  test: { early: { from: '2006-12', to: '2015-12', n: 104, gloomy: 1.71, cheerful: 0.84, gap: 0.87, gloomy_beat: 54, per_month: 10 }, late: { from: '2016-01', to: '2025-11', n: 113, gloomy: 11.4, cheerful: 5.83, gap: 5.57, gloomy_beat: 64, per_month: 11.8 }, verdict: 'no edge' },
};

test('tiles and the country table: the US first, gloomy and cheerful marked', () => {
  const t = W.tiles(DOC); assert.match(t, /2 of 100/); assert.match(t, /69 of 100/);
  const h = W.countriesHtml(DOC);
  assert.ok(h.indexOf("data-cf-a='USA'") < h.indexOf("data-cf-a='MEX'")); assert.match(h, /class='dn'>2</); assert.match(h, /class='up'>86</);
});

test('ranks so far, history line, world and the test', () => {
  const r = W.ranks([['2001-01', 1], ['2001-02', 2]]); assert.equal(r.length, 0);
  const s = W.lineSvg(W.oneSeries(DOC, 'USA'), 900, 'US'); assert.equal((s.match(/data-cf-line=/g) || []).length, 2);
  const w = W.worldSvg(DOC.world, 900); assert.equal((w.match(/data-cf-w=/g) || []).length, 300);
  const tt = W.testHtml(DOC); assert.match(tt, /No edge/); assert.match(tt, /lean that way/); assert.equal((tt.match(/data-cf-t=/g) || []).length, 2);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-world-confidence">/);
  for (const id of ['s-countries', 's-one', 's-world', 's-test', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-world-confidence.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(PAGE, /CC BY 4\.0/);
  assert.match(GO, /id: "CONF"[^\n]*href: "\/world-confidence\.html"/);
});
