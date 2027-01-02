'use strict';
// GDP breakdown page (jh-gdp.js on gdp.html), from justhodl-gdp-breakdown (BEA contributions, GDPNow through FRED).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const G = require(path.join(R, 'jh-gdp.js'));
const PAGE = fs.readFileSync(path.join(R, 'gdp.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const qs = Array.from({ length: 60 }, (_, i) => (2012 + Math.floor(i / 4)) + '-Q' + (1 + i % 4));
const line = (f) => qs.map((q, i) => [q, f(i)]);
const DOC = {
  newest: '2026-Q3', gdp: { q: '2026-Q3', v: 4.3, yoy: 2.3, prev: 2.2, long: 2.6, neg_last8: 0 },
  rows: [{ c: 'DPCERY2Q224SBEA', n: 'Consumer spending', lv: 0, v: 2.64, prev: 2.5, avg4: 1.7, avg4_y: 1.8, long: 1.9, share: 61 }, { c: 'DGDSRY2Q224SBEA', n: 'Goods', lv: 1, v: 0.99, prev: 0.9, avg4: 0.6, avg4_y: 0.6, long: 0.8, share: 23 },
    { c: 'A019RY2Q224SBEA', n: 'Net exports', lv: 0, v: -3.14, prev: -1.1, avg4: -1.1, avg4_y: 0.3, long: -0.2, share: -73 }],
  stack: { DPCERY2Q224SBEA: line(() => 1.8), A007RY2Q224SBEA: line(() => 0.6), A014RY2Q224SBEA: line((i) => (i % 2 ? -0.5 : 0.5)), A019RY2Q224SBEA: line(() => -0.3), A822RY2Q224SBEA: line(() => 0.3) },
  growth: [{ c: 'A191RL1Q225SBEA', n: 'Real GDP', q: '2026-Q3', v: 4.3, prev: 2.2, avg4: 2.3, long: 2.6, line: line(() => 2.4) }, { c: 'PB0000031Q225SBEA', n: 'Core', q: '2026-Q3', v: 5.5, prev: 4.6, avg4: 3.4, long: 3.0, line: line(() => 3) },
    { c: 'A261RL1Q225SBEA', n: 'GDI', q: '2026-Q3', v: 4.6, prev: 2.3, avg4: 2.9, long: 2.7, line: line(() => 2) }],
  years: Array.from({ length: 96 }, (_, i) => [1930 + i, i % 9 ? 3 : -2]), now: [['2026-Q4', 0.78]],
  test: { early: { from: '1948-Q1', n: 192, gdp_then_gdp: 0.34, core_then_gdp: 0.42 }, late: { from: '1996-Q1', n: 122, gdp_then_gdp: -0.17, core_then_gdp: -0.1 }, verdict: 'no edge' },
};

test('tiles and parts: GDP first, contributions signed', () => {
  const t = G.tiles(DOC); assert.match(t, /4\.3%/); assert.match(t, /0\.8%/); assert.match(t, /2026 Q4/);
  const h = G.partsHtml(DOC);
  assert.ok(h.indexOf('Real GDP growth') < h.indexOf("data-gd-c='DPCERY2Q224SBEA'")); assert.match(h, /class='up'>\+2\.64/); assert.match(h, /class='dn'>-3\.14/);
});

test('stack, lines, growth table, years and the test', () => {
  const s = G.stackSvg(DOC, 40, 900); assert.equal((s.match(/data-gd-q=/g) || []).length, 40); assert.match(s, /data-gd-line='gdp'/);
  assert.equal((G.stackSvg(DOC, 'all', 900).match(/data-gd-q=/g) || []).length, 60);
  assert.match(G.lineSvg(DOC.stack.DPCERY2Q224SBEA, 800, { k: 'one' }), /data-gd-line='one'/);
  assert.match(G.growthHtml(DOC), /data-gd-g='PB0000031Q225SBEA'/);
  assert.equal((G.yearsSvg(DOC.years, 800).match(/data-gd-y=/g) || []).length, 96);
  const tt = G.testHtml(DOC); assert.match(tt, /No edge/); assert.equal((tt.match(/data-gd-t=/g) || []).length, 2);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-gdp-breakdown">/);
  for (const id of ['s-parts', 's-stack', 's-one', 's-growth', 's-years', 's-test', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-gdp.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(GO, /id: "GDPB"[^\n]*href: "\/gdp\.html"/);
});
