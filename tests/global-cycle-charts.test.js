'use strict';
// The month-by-month charts on the global business cycle page (global-cycle.html + jh-global-cycle-charts.js), against
// a small document in the shape justhodl-global-business-cycle writes to data/global-business-cycle-composite-history.json.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const G = require(path.join(R, 'jh-global-cycle-charts.js'));
const PAGE = fs.readFileSync(path.join(R, 'global-cycle.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-global-cycle-charts.js'), 'utf8');

function months(n) { const out = []; for (let i = 0; i < n; i++) { const y = 2004 + Math.floor(i / 12), m = (i % 12) + 1; out.push(y + '-' + String(m).padStart(2, '0')); } return out; }
const M = months(30);
const DOC = {
  engine_version: '3.0.5', generated_at: '2026-12-11T12:02:08Z',
  global: M.map((m, i) => ({ period: m, cli: 101 - i * 0.1, expansion_breadth_pct: 60 - i, breadth_unweighted_pct: 50 - i, n: 3 })),
  by_country: {
    USA: { region: 'North America', gdp_weight: 25, history: M.map((m, i) => ({ period: m, cli: 102 - i * 0.1, phase: i < 20 ? 'EXPANSION' : 'AT_RISK' })) },
    DEU: { region: 'Europe', gdp_weight: 5, history: M.map((m) => ({ period: m, cli: 99, phase: 'RECESSION' })) },
    FRA: { region: 'Europe', gdp_weight: 15, history: M.map((m) => ({ period: m, cli: 101, phase: 'RECOVERY' })) },
    ZZZ: { region: 'Antarctica', gdp_weight: 0, history: M.map((m) => ({ period: m, cli: 50, phase: 'RECESSION' })) }
  }
};

test('one row a month: the engine\'s world figures, regions weighted by output, the output in each phase', () => {
  const L = G.rows(DOC);
  assert.equal(L.length, 30);
  assert.deepEqual([L[0].m, L[29].m], ['2004-01', '2006-06']);
  assert.equal(L[0].world, 101);
  assert.equal(L[0].expansion, 60);
  assert.equal(L[0].na, 102);
  assert.equal(L[0].eu, 100.5);                       // (5 x 99 + 15 x 101) / 20; a weight of 0 counts for nothing
  assert.equal(L[0].ap, null);                        // no Asia-Pacific country in this document
  assert.deepEqual([L[0].ph_expansion, L[0].ph_recession, L[0].ph_recovery, L[0].ph_at_risk], [55.6, 11.1, 33.3, 0]);
  assert.deepEqual([L[29].ph_expansion, L[29].ph_at_risk], [0, 55.6]);
  assert.equal(L[2].world_3m, null);
  assert.equal(L[3].world_3m, -0.3);
  assert.deepEqual(G.rows({}), []);
});

test('the world index under 100 is shaded, stretch by stretch', () => {
  assert.deepEqual(G.below(G.rows(DOC)), [{ start: '2004-12', end: '2006-06' }]);
  assert.deepEqual(G.below([{ m: '2020-01', world: 99 }, { m: '2020-02', world: 101 }, { m: '2020-03', world: 98 }]), [{ start: '2020-01', end: '2020-01' }, { start: '2020-03', end: '2020-03' }]);
});

test('four charts, each with its note and the model named as its source', () => {
  const L = G.rows(DOC);
  assert.deepEqual(Object.keys(G.CHARTS), ['world', 'breadth', 'regions', 'phases']);
  for (const id of Object.keys(G.CHARTS)) {
    const h = G.chartHtml(DOC, L, id, 'all', 800);
    assert.match(h, new RegExp('data-mc-chart="' + id + '"'));
    assert.match(h, /<polyline/);
    assert.match(h, /JustHodl global business cycle model, engine version 3\.0\.5/);
  }
  assert.match(G.chartHtml(DOC, L, 'world', 'all', 800), /class="mc-band"/);
  assert.match(G.chartHtml(DOC, L, 'world', 'all', 800), /class="mc-ref"/);
  assert.match(G.CHARTS.world.note, /100 is each economy's own long-run norm/);
  assert.match(G.chartHtml(DOC, [], 'world', 'all', 800), /Not in this reading/);
  assert.deepEqual(G.spanList(L).map((s) => s[1]), ['5 years', '10 years', 'Since 2004']);
  assert.match(G.chartHtml(DOC, L, 'world', 'all', 800), /class="mc-val"[^>]*>98\.1 Jun 06</, 'on a desk the end label names its month');
  assert.match(G.chartHtml(DOC, L, 'world', 'all', 330), /class="mc-val"[^>]*>98\.1</, 'on a phone it leaves the month to the figures under the chart');
});

test('every month in a table, newest first, and a line that says what the reading holds', () => {
  const L = G.rows(DOC);
  const t = G.figuresHtml(L, 2);
  assert.equal((t.match(/<tr>/g) || []).length, 3);
  assert.ok(t.indexOf('June 2006') < t.indexOf('May 2006'));
  assert.match(G.figuresHtml(L), /January 2004/);
  assert.match(G.statusText(DOC, L), /^30 months, January 2004 to June 2006 · world index 98\.10 in June 2006, −0\.30 in three months/);
  assert.match(G.figuresHtml([]), /No month is in this reading/);
});

test('the page carries the chart section, the chart kit before the module, and no markup injection', () => {
  for (const id of ['gc-status', 'gc-spans', 'gc-world', 'gc-breadth', 'gc-regions', 'gc-phases', 'gc-figures', 'gc-figures-open', 'gc-figures-count']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('/jh-month-charts.js') < PAGE.indexOf('/jh-global-cycle-charts.js'));
  assert.ok(PAGE.indexOf('class="stats"') < PAGE.indexOf('id="s-gc-charts"'));
  assert.ok(PAGE.indexOf('id="s-gc-charts"') < PAGE.indexOf('<h2>Country readings'));
  assert.match(PAGE, /not the OECD's official leading indicator/);
  assert.ok(!PAGE.includes('innerHTML'));
  assert.match(SRC, /data\/global-business-cycle-composite-history\.json/);
  assert.ok(!/Math\.random/.test(SRC));
});
