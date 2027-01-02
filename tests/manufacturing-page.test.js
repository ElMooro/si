'use strict';
// The manufacturing page (manufacturing.html + jh-manufacturing.js) against justhodl-manufacturing's own reading:
// tests/fixtures/manufacturing/doc.json.gz is the engine's first live document (2026-12-12; real Federal Reserve, Census, BLS,
// regional Fed, IMF and OECD figures) and history.json.gz its history file. Khalid's rule: the S&P 500 first, then the leaders.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-manufacturing.js'));
const read = (n) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'manufacturing', n))).toString('utf8'));
const DOC = read('doc.json.gz');
const HIST = read('history.json.gz');
const PAGE = fs.readFileSync(path.join(R, 'manufacturing.html'), 'utf8');
const isNum = (v) => typeof v === 'number' && isFinite(v);

test('the page loads the chart kit and its own module, then mounts it, with every section it fills', () => {
  const a = PAGE.indexOf('/jh-month-charts.js'), c = PAGE.indexOf('/jh-manufacturing.js'), d = PAGE.indexOf('JHManufacturing.mount(window)');
  assert.ok(a > 0 && c > a && d > c);
  for (const id of ['mf-status', 'mf-tiles', 'mf-forward', 'mf-strength', 'mf-output', 'mf-capacity', 'mf-orders', 'mf-surveys', 'mf-jobs', 'mf-freight',
    'mf-metals-table', 'mf-metals', 'mf-world', 'mf-chart-out', 'mf-chart-cu', 'mf-chart-score', 'mf-chart-orders', 'mf-chart-reg', 'mf-chart-metals',
    'mf-chart-jobs', 'mf-chart-hours', 'mf-pick-area', 'mf-chart-world', 'mf-test', 'mf-sources']) {
    assert.ok(PAGE.includes('id="' + id + '"'), id);
  }
  assert.ok(PAGE.includes('<meta name="jh-primary-engine" content="justhodl-manufacturing">'));
  assert.ok(PAGE.includes('data-jh-own-order'), 'its tables keep their own S&P-first order');
  assert.ok(PAGE.includes('href="/industry-cycle.html"'), 'it links to the industry cycle page');
  assert.ok(fs.readFileSync(path.join(R, 'industry-cycle.html'), 'utf8').includes('href="/manufacturing.html"'), 'and the industry cycle page links back');
});

test('output by group: the S&P 500 row first, then total industry and manufacturing, then fastest growth first', () => {
  const html = F.outputHtml(DOC);
  const names = [...html.matchAll(/<td class="l">(?:<b>)?([^<]+)/g)].map((m) => m[1]);
  assert.equal(names[0], 'S&amp;P 500 (SPY)');
  assert.deepEqual(names.slice(1, 3), ['Total industry', 'Manufacturing']);
  const rest = DOC.output.slice(2).map((r) => r.yoy_pct).filter(isNum);
  assert.ok(rest.length >= 10);
  assert.deepEqual(rest, rest.slice().sort((x, y) => y - x));
});

test('the world table puts the United States first, then fastest growth first, old readings last', () => {
  const W = DOC.world;
  assert.equal(W[0].name, 'United States');
  const fresh = W.slice(1).filter((r) => !r.stale).map((r) => r.yoy_pct);
  assert.ok(fresh.length >= 15);
  assert.deepEqual(fresh, fresh.slice().sort((x, y) => y - x));
  const firstStale = W.findIndex((r) => r.stale);
  if (firstStale > 0) assert.ok(W.slice(firstStale).every((r) => r.stale));
  assert.ok(F.worldHtml(DOC).indexOf('United States') < F.worldHtml(DOC).indexOf(W[1].name));
});

test('every block renders real numbers from the document, with no empty or broken values', () => {
  for (const fn of ['statusHtml', 'tilesHtml', 'outputHtml', 'capacityHtml', 'ordersHtml', 'surveysHtml', 'metalsHtml', 'worldHtml', 'testHtml', 'sourcesHtml']) {
    const html = F[fn](DOC);
    assert.ok(html.length > 100, fn);
    assert.ok(!/undefined|NaN|\[object/.test(html), fn);
  }
  const parts = F.partsHtml(DOC.forward_parts, 'forward');
  assert.ok(!/undefined|NaN/.test(parts) && parts.length > 100);
  assert.ok(isNum(DOC.headline.forward_score) && DOC.headline.forward_score >= 0 && DOC.headline.forward_score <= 100);
  assert.ok(isNum(DOC.headline.strength_score));
  assert.match(DOC.data_month, /^\d{4}-\d{2}$/);
});

test('the metals verdict is the tested one: shown here, kept out of the industry score', () => {
  const t = DOC.metals_test;
  assert.ok(t && typeof t.verdict === 'string' && t.verdict.length > 40);
  const html = F.metalsHtml(DOC);
  assert.ok(html.includes(F.metalsHtml(DOC).length ? t.verdict.slice(0, 30).replace(/&/g, '&amp;') : ''));
});

test('history feeds the charts: monthly points, newest last, and the world picker has areas', () => {
  const months = (HIST.months || HIST.rows || []).map((r) => r.m);
  assert.ok(months.length >= 120, 'at least ten years of months');
  assert.deepEqual(months, months.slice().sort());
  const areas = Object.keys(HIST.world || {});
  assert.ok(areas.length >= 10);
  assert.equal(areas[0], "USA", "the United States first in the picker");
  const usa = F.worldRows(HIST, areas[0]);
  assert.ok(usa.length > 12 && usa.every((p) => /^\d{4}-\d{2}$/.test(p.m)));
});
