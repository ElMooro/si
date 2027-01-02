'use strict';
// The trend turns page (trend-turns.html + jh-trend-turns.js) against justhodl-trend-turns' own reading:
// tests/fixtures/trend-turns/doc.json.gz is the engine's document built from real monthly data on 2026-12-12
// (141 official series the engine pages' long view draws, since 1996). Khalid's rule: the S&P 500 first.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const T = require(path.join(R, 'jh-trend-turns.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'trend-turns', 'doc.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'trend-turns.html'), 'utf8');
const firstName = (html) => { const m = html.match(/data-tt-open="([^"]+)"/); return m && m[1]; };

test('the page loads the long view kit, then its own module, then mounts it, with every section it fills', () => {
  const a = PAGE.indexOf('/jh-long-history.js'), b = PAGE.indexOf('/jh-trend-turns.js'), c = PAGE.indexOf('JHTrendTurns.mount(window)');
  assert.ok(a > 0 && b > a && c > b);
  for (const id of ['tt-status', 'tt-tiles', 'tt-breadth', 'tt-tip', 'tt-turns', 'tt-recent', 'tt-long', 'tt-losing', 'tt-gaining', 'tt-board', 'tt-test', 'tt-sources']) {
    assert.ok(PAGE.includes('id="' + id + '"'), id);
  }
  assert.ok(PAGE.includes('<meta name="jh-primary-engine" content="justhodl-trend-turns">'));
  assert.ok(PAGE.includes('data-jh-own-order'), 'its tables keep their own S&P-first order');
  assert.ok(PAGE.includes('data-jh-no-long-history'), 'the page draws its own long view, not the page-foot one');
});

test('the document reads all 141 measures with the S&P 500 first', () => {
  assert.equal(DOC.measures_read, 141);
  assert.equal(DOC.measures[0].key, 'spx');
  assert.match(DOC.head.month, /^\d{4}-\d{2}$/);
  assert.ok(DOC.breadth[0].m === '1996-01');
});

test('every table puts the S&P 500 first and draws no broken values', () => {
  for (const html of [T.recentTable(DOC, 6), T.recentTable(DOC, 12), T.stateTable(DOC, 'losing_steam'), T.boardTable(DOC, 'all'), T.boardTable(DOC, 'economy'), T.boardTable(DOC, 'markets')]) {
    assert.ok(html.length > 200);
    assert.equal(firstName(html), 'spx');
    assert.ok(!/undefined|NaN|\[object/.test(html));
  }
  const tb = T.testBlock(DOC);
  assert.ok(tb.length > 200 && !/undefined|NaN/.test(tb));
});

test('the recent turns filter narrows by months', () => {
  const rows = (h) => (h.match(/<tr/g) || []).length;
  assert.ok(rows(T.recentTable(DOC, 3)) <= rows(T.recentTable(DOC, 6)));
  assert.ok(rows(T.recentTable(DOC, 6)) < rows(T.recentTable(DOC, 12)));
});

test('the board filters keep only the measures they name', () => {
  const keys = (h) => [...h.matchAll(/data-tt-open="([^"]+)"/g)].map((m) => m[1]);
  const all = new Set(keys(T.boardTable(DOC, 'all')));
  assert.ok(all.size >= 141);
  const by = Object.fromEntries(DOC.measures.map((m) => [m.key, m]));
  for (const k of keys(T.boardTable(DOC, 'waiting')).filter((k) => k !== 'spx')) assert.equal(by[k].state, 'waiting', k);
  for (const k of keys(T.boardTable(DOC, 'markets')).filter((k) => k !== 'spx')) assert.ok(by[k].market, k);
});

test('both charts are full SVGs with numbers only', () => {
  for (const svg of [T.breadthSvg(DOC, {}), T.breadthSvg(DOC, { markets: true, from: '2016-01' }), T.turnsSvg(DOC, {})]) {
    assert.ok(svg.startsWith('<svg') && svg.endsWith('</svg>'));
    assert.ok(!/NaN|undefined|Infinity/.test(svg));
  }
  assert.ok(T.breadthSvg(DOC, {}).includes('class="tt-cur"'));
});
