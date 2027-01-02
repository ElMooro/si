'use strict';
// Currency valuation monitor page (jh-fx-value.js on fx-value.html), from justhodl-fx-value (BIS effective exchange rates).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const W = require(path.join(R, 'jh-fx-value.js'));
const PAGE = fs.readFileSync(path.join(R, 'fx-value.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const row = (c, n, g, pct) => ({ c, n, m: '2026-11', v: 100 + g, since: '1994-01', gap_all: g, gap10: g, gap10_1y: g - 2, pct, real12: 1.3, nom12: 0.5, nom36: -0.1 });
const DOC = {
  newest: '2026-11', counts: { currencies: 3, long: 2 },
  rows: [row('US', 'United States', 6.4, 96), row('CO', 'Colombia', 30, 94), row('JP', 'Japan', -21, 3)],
  world: Array.from({ length: 300 }, (_, i) => { const y = 2001 + Math.floor(i / 12), m = 1 + i % 12; return [y + '-' + String(m).padStart(2, '0'), (i % 20) - 10, 5, 15, 4]; }),
  lines: { US: { real: ['1994-01', Array.from({ length: 395 }, (_, i) => 100 + Math.sin(i / 20) * 10)], nom: ['1994-01', Array.from({ length: 395 }, (_, i) => 100 + i / 10)], real_long: null } },
  styles: { m: '2026-11', rows: [{ c: 'US', n: 'United States', carry: -0.38, value: -6.4, momentum: 0.56, score: -0.13, zc: -0.31, zv: -0.38, zm: 0.29 }, { c: 'TR', n: 'Turkiye', carry: 31.75, value: -8.2, momentum: -15.1, score: 0.63, zc: 5, zv: -0.57, zm: -2.54 }] },
  style_test: { all: { early: { gap: 4.42 }, late: { gap: 1.79, top_beat: 61 }, verdict: 'held up in both periods' }, carry: { early: { gap: 6.07 }, late: { gap: 3.2, top_beat: 74 }, verdict: 'held up in both periods' } },
  test: { early: { from: '1974-01', to: '2010-12', n: 444, cheap: 0.24, dear: -1.57, gap: 1.81, cheap_beat: 60, per_month: 25 }, late: { from: '2011-01', to: '2024-11', n: 167, cheap: -0.43, dear: -0.61, gap: 0.18, cheap_beat: 49, per_month: 25 }, verdict: 'no edge' },
};

test('tiles and the currency table: the dollar first, dear and cheap marked', () => {
  const t = W.tiles(DOC); assert.match(t, /6% dear/); assert.match(t, /rank 96/);
  const h = W.currenciesHtml(DOC);
  assert.ok(h.indexOf("data-fv-a='US'") < h.indexOf("data-fv-a='CO'")); assert.match(h, /class='dn'>\+30\.0%/); assert.match(h, /class='up'>-21\.0%/);
});

test('history line with its ten-year average, world and the test', () => {
  const s = W.lineSvg(W.oneSeries(DOC, 'US'), 900, 'US'); assert.equal((s.match(/data-fv-line=/g) || []).length, 3);
  assert.equal(W.trail([['2001-01', 1], ['2001-02', 3]], 2)[0][1], 2);
  const w = W.worldSvg(DOC.world, 900); assert.equal((w.match(/data-fv-w=/g) || []).length, 300);
  const tt = W.testHtml(DOC); assert.match(tt, /No edge/); assert.match(tt, /leaned that way/); assert.equal((tt.match(/data-fv-t=/g) || []).length, 2);
});

test('carry, value and momentum scores and their test', () => {
  const h = W.stylesHtml(DOC);
  assert.ok(h.indexOf("data-fv-s='US'") < h.indexOf("data-fv-s='TR'")); assert.match(h, /data-fv-st='carry'/); assert.match(h, /held up in both periods/);
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-fx-value">/);
  for (const id of ['s-currencies', 's-one', 's-world', 's-test', 's-styles', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-fx-value.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(PAGE, /cite the BIS/);
  assert.match(GO, /id: "FXVAL"[^\n]*href: "\/fx-value\.html"/);
});
