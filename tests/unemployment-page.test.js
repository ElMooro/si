'use strict';
// The unemployment page (unemployment.html + jh-unemployment.js) against justhodl-unemployment's own reading:
// tests/fixtures/unemployment/doc.json.gz is the engine's published document, history.json.gz and
// world-history.json.gz cut-down copies of its history files (real FRED, Eurostat, OECD, ILO, Hong Kong C&SD and BCRP
// figures, December 2026). Khalid's rule: leaders on top, the headline (here the United States) first.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-unemployment.js'));
const read = (n) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'unemployment', n))).toString('utf8'));
const DOC = read('doc.json.gz');
const HIST = read('history.json.gz');
const WH = read('world-history.json.gz');
const GEO = JSON.parse(fs.readFileSync(path.join(R, 'assets', 'us-states.json'), 'utf8'));
const PAGE = fs.readFileSync(path.join(R, 'unemployment.html'), 'utf8');
const isNum = (v) => typeof v === 'number' && isFinite(v);

test('the page loads the chart kit, the world map kit and its own module, then mounts it', () => {
  const a = PAGE.indexOf('/jh-month-charts.js'), b = PAGE.indexOf('/jh-world-map.js'), c = PAGE.indexOf('/jh-unemployment.js'), d = PAGE.indexOf('JHUnemployment.mount(window)');
  assert.ok(a > 0 && b > a && c > b && d > c);
  for (const id of ['ue-status', 'ue-tiles', 'ue-map', 'ue-find', 'ue-world', 'ue-stlayers', 'ue-statemap', 'ue-states', 'ue-us', 'ue-claims', 'ue-focus', 'ue-europe',
    'ue-chart-us', 'ue-chart-sahm', 'ue-chart-claims', 'ue-pick-us', 'ue-chart-pick', 'ue-pick-state', 'ue-chart-state', 'ue-pick-country', 'ue-chart-country', 'ue-method', 'ue-sources']) {
    assert.ok(PAGE.includes('id="' + id + '"'), id);
  }
  assert.ok(PAGE.includes('<meta name="jh-primary-engine" content="justhodl-unemployment">'));
});

test('every country: the United States first, then the aggregates, then lowest rate first, old readings last', () => {
  const html = F.worldTableHtml(DOC);
  const isos = [...html.matchAll(/data-ue-iso="([^"]+)"/g)].map((m) => m[1]);
  assert.equal(isos[0], 'USA');
  const rows = isos.map((i) => DOC.world.find((r) => r.iso === i));
  const aggs = rows.slice(1).findIndex((r) => !r.aggregate) + 1;
  assert.ok(aggs >= 2, 'aggregates follow the United States');
  assert.ok(rows.slice(aggs).every((r) => !r.aggregate));
  const ranked = rows.slice(aggs).filter((r) => !r.stale).map((r) => r.value).filter(isNum);
  assert.ok(ranked.length >= 10);
  assert.deepEqual(ranked, ranked.slice().sort((x, y) => x - y));
  const firstStale = rows.findIndex((r) => r.stale);
  if (firstStale > 0) assert.ok(rows.slice(firstStale).every((r) => r.stale));
  assert.equal(isos.length, DOC.world.length);
  // the fixture is the first reading (2026-12-12 04:43 UTC), taken before the engine named CHI (the World Bank's Channel Islands)
  assert.deepEqual([...html.matchAll(/>([A-Z]{3})<\/button>/g)].map((m) => m[1]).filter((c) => c !== 'CHI'), [], 'every country has a name');
  const find = [...F.worldTableHtml(DOC, 'south korea').matchAll(/data-ue-iso="([^"]+)"/g)].map((m) => m[1]);
  assert.deepEqual(find, ['KOR']);
});

test('states: lowest rate first under the United States row, with changes and claims', () => {
  const html = F.statesTableHtml(DOC);
  const sts = [...html.matchAll(/data-ue-st="([^"]+)"/g)].map((m) => m[1]);
  assert.equal(sts.length, DOC.states.length);
  const vals = sts.map((s) => DOC.states.find((r) => r.st === s).value);
  assert.deepEqual(vals, vals.slice().sort((x, y) => x - y));
  assert.ok(html.indexOf('United States') < html.indexOf('data-ue-st='));
  assert.ok(DOC.states.filter((s) => isNum(s.chg_12m)).length >= Math.min(50, DOC.states.length - 1));
  const svg = F.statesMapSvg(DOC, GEO, 'rate');
  assert.equal((svg.match(/<path /g) || []).length, Object.keys(GEO.states).length);
  for (const layer of ['chg', 'gap', 'claims']) assert.match(F.statesMapSvg(DOC, GEO, layer), /class="ws-legend"/);
});

test('status, tiles and US measures read as words and figures', () => {
  const st = F.statusHtml(DOC);
  assert.match(st, /US unemployment is <b>\d+\.\d%<\/b>/);
  const tiles = F.tilesHtml(DOC);
  for (const w of ['United States', 'Sahm rule', 'U-6', 'Job openings per unemployed', 'Initial jobless claims', 'Continuing claims', 'Hong Kong', 'Chile', 'Peru', 'Korea']) assert.ok(tiles.includes(w), w);
  const us = F.usTablesHtml(DOC);
  for (const g of DOC.us.groups.filter((g) => DOC.us.measures.some((m) => m.group === g))) assert.ok(us.includes(g.replace(/&/g, '&amp;')), g);
  assert.match(us, /fred\.stlouisfed\.org\/series\/UNRATE/);
  assert.match(F.claimsHtml(DOC), /Initial jobless claims/);
});

test('Hong Kong, Chile, Peru and Korea in that order, each with its source and chart rows', () => {
  const html = F.focusHtml(DOC);
  const order = [...html.matchAll(/data-ue-focus="([^"]+)"/g)].map((m) => m[1]);
  assert.deepEqual(order, ['HKG', 'CHL', 'PER', 'KOR']);
  assert.match(html, /Lima/);
  assert.match(html, /Adequately employed \(thousands\)<\/td><td><b>[\d,]+<\/b>/);
  for (const iso of order) assert.ok(F.focusRows(WH, iso).length > 12, iso);
  assert.ok(F.focusRows(WH, 'HKG').every((r) => /^\d{4}-\d{2}$/.test(r.m)));
});

test('the world map model: four layers, four boards, a sheet for a country', () => {
  const M = F.worldModel(DOC, WH);
  assert.deepEqual(M.layers.map((l) => l.key), ['rate', 'chg', 'youth', 'gap']);
  const kor = M.layers[0].value('KOR');
  assert.ok(kor && isNum(kor.v));
  const rising = DOC.world.find((r) => !r.aggregate && !r.stale && r.chg_12m > 0);
  if (rising) assert.ok(M.layers[1].value(rising.iso).v < 0, 'a rise colours red');
  assert.deepEqual(M.boards().map((b) => b.title), ['Lowest unemployment', 'Highest unemployment', 'Rising fastest', 'Falling fastest']);
  const low = M.boards()[0].rows.map((r) => DOC.world.find((w) => w.iso === r.iso).value);
  assert.deepEqual(low, low.slice().sort((x, y) => x - y));
  assert.match(M.sheet('KOR'), /<svg/);
  assert.ok(M.countries().length >= 10);
});

test('history shapes for the charts: recession bands, monthly claims, quarters as months', () => {
  const bands = F.bandsOf(HIST);
  assert.ok(bands.some((b) => b.start === '2008-01' && b.end === '2009-06'));
  const cl = F.weeklyRows(HIST, ['ICSA'], 1000);
  assert.ok(cl.length > 20 && cl.every((r) => /^\d{4}-\d{2}$/.test(r.m)));
  assert.equal(F.toMonth('2026-Q3'), '2026-09');
  assert.equal(F.toMonth('2025'), '2025-12');
  const sr = F.stateRows(HIST, DOC.states[0].st);
  assert.ok(sr.length > 100 && sr.some((r) => isNum(r.s) && isNum(r.u)));
  assert.ok(F.usRows(HIST, ['UNRATE', 'U6RATE']).length > 300);
});

test('method and sources name every source and what is not covered', () => {
  const s = F.sourcesHtml(DOC);
  for (const src of DOC.sources) assert.ok(s.includes(src.link.replace(/&/g, '&amp;')), src.key);
  assert.match(s, /does not cover/);
  assert.match(F.methodHtml(DOC), /Sahm-style gap/);
});
