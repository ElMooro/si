'use strict';
// The smart money heat maps on the ETF holdings desk (jh-smart-money-heat.js) against a real
// data/smart-money-heat.json from justhodl-smart-money-heat, cut short by tests/fixtures/smart-money-heat/make_fixture.py.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const H = require(path.join(R, 'jh-smart-money-heat.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'smart-money-heat', 'doc.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'etf-holdings-desk.html'), 'utf8');
const tiles = (svg) => [...svg.matchAll(/data-smh-tip="([^"]*)"(?: data-smh-link="([^"]*)")?/g)].map((m) => ({ tip: m[1], link: m[2] }));

test('the desk carries the heat map section first, with every block and tab it fills', () => {
  const sec = PAGE.indexOf('id="s-heat"'), boards = PAGE.indexOf('id="s-boards"');
  assert.ok(sec > 0 && sec < boards);
  for (const id of ['smh-status', 'smh-host', 'smh-risk', 'smh-flows', 'smh-years', 'smh-quarters', 'smh-mmf', 'smh-crowd-stocks', 'smh-etf-owned',
    'smh-grid-stocks', 'smh-crowd-funds', 'smh-grid-funds', 'smh-boards', 'smh-markets', 'smh-tip']) {
    assert.ok(PAGE.includes('id="' + id + '"'), id);
  }
  for (const v of H.VIEWS) assert.ok(PAGE.includes('data-smh-view="' + v[0] + '"'), v[0]);
  const s = PAGE.indexOf('/jh-smart-money-heat.js'), m = PAGE.indexOf('JHSmartMoneyHeat.mount(window)');
  assert.ok(s > 0 && m > s);
});

test('risk tiles read every window and say how much of each $100 went to stocks', () => {
  const html = H.riskTiles(DOC);
  for (const r of DOC.risk) assert.ok(html.includes(r.verdict) && html.includes(r.label), r.w);
  assert.match(html, /of every \$100<\/b> that moved went to stock funds/);
});

test('the flow grid puts stocks first with the S&P 500 funds on top, and covers cash, bonds, crypto and metals', () => {
  const html = H.flowGridHtml(DOC);
  const first = html.indexOf('S&amp;P 500 funds');
  assert.ok(first > 0 && first < html.indexOf('Treasuries'));
  for (const g of ['Stocks', 'Bonds', 'Money market', 'Crypto', 'Gold and metals', 'Commodities']) assert.ok(html.includes('<b>' + g + '</b>'), g);
});

test('crowding maps are treemaps of the most held, S&P 500 members leading, with links to the desk', () => {
  for (const mode of ['quarter', 'year']) {
    const t = tiles(H.crowdMap(DOC, 'stocks', mode));
    assert.ok(t.length >= 30, mode);
    assert.ok(t.some((x) => /^MSFT/.test(x.tip)) && t.every((x) => /^s=/.test(x.link || 's=')), mode);
  }
  const f = tiles(H.crowdMap(DOC, 'funds', 'quarter'));
  assert.ok(f.some((x) => /^SPY/.test(x.tip)) && f.some((x) => /^f=/.test(x.link || '')));
  assert.ok(tiles(H.etfOwnedMap(DOC)).length > 10);
  assert.match(H.crowdGridHtml(DOC, 'stocks'), /MSFT/);
});

test('boards: buying, selling, accumulating, distributing and just starting, big companies and S&P 500 first', () => {
  const html = H.boardsHtml(DOC, 'stocks');
  for (const b of H.BOARDS) assert.ok(html.includes('data-smh-board="' + b[0] + '"'), b[0]);
  for (const k of ['buying', 'selling', 'accumulating', 'distributing', 'starting']) {
    const rows = DOC.boards.stocks[k];
    assert.ok(rows.every((x) => x.size >= 2e9), k + ' has no microcaps');
    const firstOther = rows.findIndex((x) => !x.sp);
    assert.ok(firstOther === -1 || rows.slice(firstOther).every((x) => !x.sp), k + ' S&P 500 members first');
  }
  assert.ok(tiles(H.boardsHtml(DOC, 'funds')).length > 20);
});

test('years go back to 1996 with a year-change view, and money funds and markets draw', () => {
  const flow = H.yearsHtml(DOC, 'flow'), yoy = H.yearsHtml(DOC, 'yoy');
  assert.match(flow, /<th>1996<\/th>/);
  assert.match(yoy, /Change vs the year before/);
  assert.match(H.moneyFundsHtml(DOC), /\$/);
  const mk = H.marketsHtml(DOC);
  assert.ok(mk.indexOf('S&amp;P 500') > 0);
  assert.match(H.statusHtml(DOC), /13F/);
});
