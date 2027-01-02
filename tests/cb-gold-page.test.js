'use strict';
// Central bank gold page (jh-cb-gold.js on cb-gold.html), from justhodl-cb-gold (IMF gold held in reserves since 1950).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const G = require(path.join(R, 'jh-cb-gold.js'));
const PAGE = fs.readFileSync(path.join(R, 'cb-gold.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const DOC = {
  world: { c: 'G001', n: 'World', t: 37162, month: '2026-10', c1: 20, c12: 812.4, c60: 3100, since2000: 4000, share_world: 100, share_res: null, streak: 5, peak_t: 38000, peak_m: '1965-12' },
  countries: [{ c: 'USA', n: 'United States', t: 8133.5, month: '2026-11', c1: 0, c12: 0, c60: 0, since2000: 0, share_world: 21.9, share_res: 72.3, streak: 0, peak_t: 20000, peak_m: '1957-12' },
              { c: 'CHN', n: 'China', t: 2435, month: '2026-10', c1: 4.2, c12: 41.7, c60: 500, since2000: 2040, share_world: 6.6, share_res: 8.1, streak: 12, peak_t: 2435, peak_m: '2026-10' }],
  buyers: [{ c: 'POL', n: 'Poland', c12: 95.1, month: '2026-11' }, { c: 'CHN', n: 'China', c12: 41.7, month: '2026-10' }],
  sellers: [],
  price: [['2026-09', 4012.5], ['2026-10', 4100.2]],
  world_years: [[1951, 100], [1952, -50], [1953, 20], [1954, 10], [1955, 5], [1960, -300]],
  world_line: Array.from({ length: 30 }, (_, i) => ['20' + String(i).padStart(2, '0') + '-12', 30000 + i * 100]),
  lines: { CHN: [['2025-01', 2200], ['2025-02', 2210]] },
  test: { early: { from: '1976-08', to: '2008-12', n: 60, avg12m: 9.5, up: 70, all_n: 300, all_avg12m: 6.1, all_up: 58 }, late: { from: '2009-01', to: '2025-10', n: 40, avg12m: 11.2, up: 75, all_n: 200, all_avg12m: 8, all_up: 60 }, verdict: 'held up in both periods' },
};

test('tiles and the buyers and sellers bars', () => {
  const t = G.tiles(DOC);
  assert.match(t, /37,162 t/); assert.match(t, /\+812/); assert.match(t, /Poland/); assert.match(t, /\$4,100/);
  assert.equal((G.flowHtml(DOC.buyers, 'buy').match(/data-cg-c=/g) || []).length, 2);
  assert.match(G.flowHtml([], 'sell'), /None in the last year/);
});

test('country table: world first, largest holders, share of reserves', () => {
  const h = G.countriesHtml(DOC);
  assert.ok(h.indexOf("data-cg-c='G001'") < h.indexOf("data-cg-c='USA'") && h.indexOf("data-cg-c='USA'") < h.indexOf("data-cg-c='CHN'"));
  assert.match(h, /72%/); assert.match(h, /8,134|8,133/);
});

test('lines, yearly bars and the test', () => {
  assert.match(G.lineSvg(DOC.world_line, 800, { price: DOC.price }), /data-cg-line='t'/);
  assert.match(G.lineSvg(DOC.lines.CHN, 800, {}), /Too few/);
  assert.equal((G.yearsSvg(DOC.world_years, 800).match(/data-cg-y=/g) || []).length, 6);
  const t = G.testHtml(DOC); assert.match(t, /1976-08 to 2008-12/); assert.match(t, /held up in both periods/); assert.match(t, /\+9\.5%/);
});

test('reserves table and the fastest falls', () => {
  const doc = Object.assign({}, DOC, { reserves: { groups: [{ c: 'G001', n: 'World', bn: 12000, c1: 10, c12: 300, p6: 1, p12: 2.5, p60: 8, dd: -0.5, month: '2026-10', group: true }],
    countries: [{ c: 'CHN', n: 'China', bn: 3300, c1: 5, c12: 40, p6: 0.5, p12: 1.2, p60: 2, dd: -0.2, month: '2026-10' }, { c: 'TUR', n: 'Turkey', bn: 60, c1: -5, c12: -30, p6: -25, p12: -33, p60: -40, dd: -35, month: '2026-10', falling: true }],
    falling: [{ c: 'TUR', n: 'Turkey', bn: 60, p6: -25 }] } });
  const h = G.reservesHtml(doc);
  assert.ok(h.indexOf("data-cg-r='G001'") < h.indexOf("data-cg-r='CHN'")); assert.match(h, /falling/); assert.match(h, /data-cg-rf='TUR'/); assert.match(h, /\$3,300B/);
  assert.match(G.reservesHtml(DOC), /next run/);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-cb-gold">/);
  for (const id of ['s-flows', 's-one', 's-years', 's-countries', 's-test', 's-reserves', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-cb-gold.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(GO, /id: "GOLDCB"[^\n]*href: "\/cb-gold\.html"/);
});
