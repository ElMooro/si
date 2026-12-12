'use strict';
// The strong vs weak industries page (industry-cycle.html + jh-industry-cycle.js) against justhodl-industry-cycle's own
// reading: tests/fixtures/industry-cycle/doc.json.gz is the engine's published document and history.json.gz four of
// its industries' month-by-month scores (real Census, Federal Reserve and BLS figures, data month 2026-10).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-industry-cycle.js'));
const read = (n) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'industry-cycle', n))).toString('utf8'));
const DOC = read('doc.json.gz');
const HIST = read('history.json.gz');
const PAGE = fs.readFileSync(path.join(R, 'industry-cycle.html'), 'utf8');

test('the page loads the chart kit, its own module and mounts it', () => {
  const a = PAGE.indexOf('/jh-month-charts.js'), b = PAGE.indexOf('/jh-industry-cycle.js'), c = PAGE.indexOf('JHIndustryCycle.mount(window)');
  assert.ok(a > 0 && b > a && c > b);
  for (const id of ['ic-status', 'ic-tiles', 'ic-mfg', 'ic-other', 'ic-grid', 'ic-pick', 'ic-chart-one', 'ic-test', 'ic-method', 'ic-sources']) {
    assert.ok(PAGE.includes('id="' + id + '"'), id);
  }
  assert.ok(PAGE.includes('<meta name="jh-primary-engine" content="justhodl-industry-cycle">'));
});

test('leaders first: industries ordered by the boom or bust score, highest at the top', () => {
  for (const part of ['manufacturing', 'other']) {
    const s = F.ordered(DOC[part]).map((r) => r.forward_score).filter((v) => typeof v === 'number');
    assert.ok(s.length >= (part === 'manufacturing' ? 20 : 10));
    assert.deepEqual(s, s.slice().sort((x, y) => y - x));
  }
});

test('the S&P 500 sits on top of both tables, then all manufacturing, then the leader', () => {
  const html = F.tableHtml(DOC, 'mfg');
  const keys = [...html.matchAll(/<tr class="[^"]*" data-ic-key="([^"]+)"/g)].map((m) => m[1]);
  const lead = F.ordered(DOC.manufacturing)[0].key, last = F.ordered(DOC.manufacturing).slice(-1)[0].key;
  assert.deepEqual(keys.slice(0, 3), ['sp500', 'all_manufacturing', lead]);
  assert.equal(keys[keys.length - 1], last);
  assert.match(html, /S&amp;P 500 \(SPY\)/);
  const other = [...F.tableHtml(DOC, 'other').matchAll(/data-ic-key="([^"]+)"/g)].map((m) => m[1]);
  assert.deepEqual(other.slice(0, 2), ['sp500', F.ordered(DOC.other)[0].key]);
});

test('each row carries the readable figures behind it', () => {
  const html = F.tableHtml(DOC, 'mfg');
  const chem = DOC.manufacturing.find((r) => r.key === 'chemicals');
  assert.ok(html.includes(chem.name));
  assert.ok(html.includes(chem.forward_score.toFixed(1)));
  assert.match(html, /vs 10y\)/);                       // capacity use against its ten-year average
  assert.match(html, /\$\d+(\.\d)?bn/);                  // orders, backlog, trade in dollars
  assert.match(html, /y\/y\)/);                          // layoff rate against a year ago
  assert.match(html, /pushes (up|down)/);                // why
});

test('status, tiles, grid, test and sources read as words and figures', () => {
  const st = F.statusHtml(DOC);
  assert.match(st, /booming or about to boom/);
  assert.ok(st.includes(DOC.headline.about_to_boom_or_booming[0]));
  const tiles = F.tilesHtml(DOC);
  assert.ok(tiles.indexOf('S&amp;P 500 (SPY)') < tiles.indexOf('All manufacturing'));
  assert.match(tiles, /Most likely to boom/);
  assert.match(tiles, /Philadelphia Fed new orders/);
  const grid = F.gridHtml(DOC);
  assert.ok(grid.indexOf('All manufacturing') < grid.indexOf(F.ordered(DOC.manufacturing)[0].name));
  const t = F.testHtml(DOC);
  assert.match(t, /\(chosen\)/);
  assert.match(t, /1996-2009|1996/);
  assert.match(t, /Before the 2001 technology bust/);
  assert.match(t, /revised data/);
  const s = F.sourcesHtml(DOC);
  assert.match(s, /census\.gov/);
  assert.match(s, /federalreserve\.gov/);
  assert.match(s, /bls\.gov/);
  assert.match(s, /What this does not cover/);
  assert.match(F.methodHtml(DOC), /own past/);
});

test('history rows feed the month charts', () => {
  const rows = F.historyRows(HIST, 'all_manufacturing');
  assert.ok(rows.length > 200);
  assert.match(rows[0].m, /^\d{4}-\d{2}$/);
  assert.equal(typeof rows[rows.length - 1].forward, 'number');
  const tide = F.tideRows(DOC);
  assert.ok(tide.length > 200 && 't0' in tide[tide.length - 1]);
  assert.deepEqual(F.historyRows(HIST, 'nope'), []);
});

test('nothing on the page or in the module writes or sends anything', () => {
  const src = fs.readFileSync(path.join(R, 'jh-industry-cycle.js'), 'utf8');
  assert.ok(!/method:\s*["']POST|XMLHttpRequest|sendBeacon|localStorage/.test(src));
});
