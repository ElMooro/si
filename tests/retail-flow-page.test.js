'use strict';
// The retail trading page (retail-flow.html, jh-retail-flow.js) against documents written by justhodl-retail-flow's own
// end-to-end test on made-up tickers (tests/fixtures/retail-flow/make_fixture.md): no licensed rows are in the repo.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-retail-flow.js'));
const load = (n) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'retail-flow', n + '.json.gz'))).toString('utf8'));
const DOC = load('retail-flow'), HIST = load('history'), TSLA = load('t-TSLA');
const PAGE = fs.readFileSync(path.join(R, 'retail-flow.html'), 'utf8');

test('the page carries every block it fills, names its engine and mounts the module', () => {
  for (const id of ['rf-status', 'rf-waiting', 'rf-tiles', 'rf-board', 'rf-map', 'rf-legend', 'rf-tip', 'rf-states', 'rf-extremes', 'rf-list-tabs', 'rf-list',
    'rf-hgrid', 'rf-pick', 'rf-chart-sen', 'rf-chart-share', 'rf-conc', 'rf-chart-conc', 'rf-sectors', 'rf-tk', 'rf-tk-form', 'rf-chart-tk', 'rf-research', 'rf-rules']) {
    assert.ok(PAGE.includes('id="' + id + '"'), id);
  }
  for (const v of F.VIEWS) assert.ok(PAGE.includes('data-rf-view="' + v[0] + '"'), v[0]);
  for (const g of F.GRIDS) assert.ok(PAGE.includes('data-rf-grid="' + g[0] + '"'), g[0]);
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-retail-flow">/);
  assert.match(PAGE, /data-jh-own-order="1"/);
  assert.ok(PAGE.indexOf('/jh-month-charts.js') < PAGE.indexOf('/jh-retail-flow.js'));
  assert.ok(PAGE.includes('JHRetailFlow.mount(window)'));
  assert.ok(PAGE.includes('https://data.nasdaq.com/databases/RTAT'), 'Nasdaq credited with a link');
});

test('while Nasdaq has the account locked the page says so and shows no live block', () => {
  const waiting = { status: 'waiting', status_note: "Nasdaq has your Data Link account locked (it answers 'account temporarily disabled').", source: DOC.source };
  assert.equal(F.live(waiting), false);
  const s = F.statusHtml(waiting);
  assert.match(s, /Waiting on Nasdaq/);
  assert.match(s, /account locked/);
  assert.match(s, /data\.nasdaq\.com\/databases\/RTAT/);
  assert.equal(F.tilesHtml(waiting), '');
  assert.equal(F.heatMap(waiting, 'sen'), '');
  assert.equal(F.live(DOC), true);
});

test('the group board puts S&P 500 stocks first and covers stocks, ETFs, crypto, metals, bonds and cash', () => {
  const keys = F.groupsInOrder(DOC).map((g) => g.key);
  assert.equal(keys[0], 'sp500');
  for (const k of ['all', 'stocks', 'etf', 'crypto', 'metals', 'lev', 'inv', 'etf_bond', 'etf_cash']) assert.ok(keys.includes(k), k);
  const html = F.boardHtml(DOC);
  assert.ok(html.indexOf('S&amp;P 500 stocks') < html.indexOf('All retail'));
  assert.match(F.tilesHtml(DOC), /S&amp;P 500 stocks[\s\S]*The S&amp;P 500 fund \(SPY\)/);
});

test('the heat map is a treemap of every tile, S&P 500 block first, each view colours it', () => {
  const svg = F.heatMap(DOC, 'sen');
  const tiles = [...svg.matchAll(/data-rf-t="([^"]+)"/g)].map((m) => m[1]);
  assert.equal(tiles.length, DOC.tiles.length);
  assert.ok(svg.indexOf('>S&amp;P 500<') > 0 && svg.indexOf('>S&amp;P 500<') < svg.indexOf('>Other stocks<'));
  for (const v of F.VIEWS) assert.match(F.heatMap(DOC, v[0]), /<svg class="rf-tm"/, v[0]);
  assert.match(F.heatMap(DOC, 'state'), /Capitulating/);
  const crypto = F.heatMap(DOC, 'sen', 'Crypto');
  assert.ok(crypto.includes('data-rf-t="IBIT"') && !crypto.includes('data-rf-t="AAPL"'));
  for (const v of F.VIEWS) assert.match(F.legendHtml(v[0]), /rf-legend/);
});

test('capitulation: TSLA is caught, and the boards put SPY first then leaders', () => {
  assert.match(F.extremesHtml(DOC), /Capitulating · 1[\s\S]*data-rf-t="TSLA"/);
  assert.match(F.stateBar(DOC), /Capitulating 1/);
  const lead = F.leadersFirst(F.rowsOf(DOC, DOC.lists.buying), 'lead').map((r) => r.t);
  assert.equal(lead[0], 'SPY');
  assert.deepEqual(lead.slice(1, 3), ['NVDA', 'AAPL'], 'leaders in stock-order order');
  const rank = F.leadersFirst(F.rowsOf(DOC, DOC.lists.buying), 'rank').map((r) => r.t);
  assert.deepEqual(rank, DOC.lists.buying.map((r) => r[0]));
  const html = F.listTable(DOC, 'buying', 'lead');
  assert.ok(html.indexOf('data-rf-t="SPY"') < html.indexOf('data-rf-t="NVDA"'));
  for (const l of F.LISTS) assert.ok(F.listTabs(DOC, 'buying').includes('data-rf-list="' + l[0] + '"'), l[0]);
});

test('history: monthly rows from the weekly file, every group in the grid, change against a year ago', () => {
  const rows = F.groupRows(HIST, 'stocks');
  assert.ok(rows.length >= 60);
  assert.ok(rows.every((r) => /^\d{4}-\d{2}$/.test(r.m)));
  assert.ok(rows.slice(-12).every((r) => typeof r.sen_yoy === 'number'), 'year-over-year filled after a year');
  assert.ok(rows.slice(-1)[0].share > 1 && rows.slice(-1)[0].share < 100, 'share shown in percent');
  for (const g of F.GRIDS) {
    const svg = F.historyGrid(DOC, HIST, g[0], 'all');
    for (const k of F.BOARD) assert.ok(svg.includes('>' + HIST.groups[k].name.replace(/&/g, '&amp;') + '<'), g[0] + ' ' + k);
  }
  assert.ok(F.historyGrid(DOC, HIST, 'sen', 'all').indexOf('>S&amp;P 500 stocks<') < F.historyGrid(DOC, HIST, 'sen', 'all').indexOf('>All retail<'));
  const c = F.concRows(HIST);
  assert.ok(c.length === rows.length && c.slice(-1)[0].top10 > 0);
});

test('concentration, sectors, what happened next and the rules all draw', () => {
  assert.match(F.concHtml(DOC), /Top 10 names[\s\S]*data-rf-t="SPY"/);
  assert.match(F.sectorsHtml(DOC), /Technology/);
  const r = F.researchHtml(DOC);
  assert.match(r, /Heavy selling/);
  assert.match(r, /Every week/);
  assert.match(r, /Capitulating/);
  const rules = F.rulesHtml(DOC);
  assert.match(rules, /CAPITULATING/);
  assert.match(rules, /Nasdaq Retail Trading Activity Tracker/);
});

test('one ticker: its read and its monthly history, opened from the address', () => {
  assert.equal(F.hashTicker('#t=tsla'), 'TSLA');
  assert.equal(F.hashTicker('#x=1&t=BRK.B'), 'BRK.B');
  assert.equal(F.hashTicker('#nothing'), null);
  const html = F.tickerHtml(DOC, TSLA);
  assert.match(html, /Capitulating/);
  assert.match(html, /Net buying/);
  const rows = F.tickerRows(TSLA);
  assert.ok(rows.length > 24 && rows.every((x) => typeof x.sen === 'number'));
});
