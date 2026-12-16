'use strict';
// The ETF holdings desk (etf-holdings-desk.html + jh-etf-holdings-desk.js) against justhodl-etf-holdings' own documents:
// tests/fixtures/etf-holdings-desk/*.json.gz come from the engine itself run over a small test set of fund files
// (make_fixtures.py), so the page is checked against the shapes it really reads.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const D = require(path.join(R, 'jh-etf-holdings-desk.js'));
const read = (n) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'etf-holdings-desk', n))).toString('utf8'));
const HEAD = read('head.json.gz'), FUNDS = read('funds.json.gz'), SPY = read('f-SPY.json.gz'), ARKK = read('f-ARKK.json.gz'), NVDA = read('s-NVDA.json.gz');
const PAGE = fs.readFileSync(path.join(R, 'etf-holdings-desk.html'), 'utf8');

test('the page mounts its module and carries every block it fills', () => {
  const b = PAGE.indexOf('/jh-etf-holdings-desk.js'), c = PAGE.indexOf('JHEtfHoldingsDesk.mount(window)');
  assert.ok(b > 0 && c > b);
  for (const id of ['eh-status', 'eh-q', 'eh-bought', 'eh-sold', 'eh-new', 'eh-afunds', 'eh-fund-tiles', 'eh-mix', 'eh-weights', 'eh-changes', 'eh-holdings', 'eh-overlap', 'eh-stock', 'eh-funds', 'eh-notes']) {
    assert.ok(PAGE.includes('id="' + id + '"'), id);
  }
  assert.ok(PAGE.includes('<meta name="jh-primary-engine" content="justhodl-etf-holdings">'));
  assert.ok(PAGE.includes('data-jh-own-order="1"'));
  assert.ok(!/cusip|isin/i.test(PAGE + fs.readFileSync(path.join(R, 'jh-etf-holdings-desk.js'), 'utf8')));
});

test('every fund list puts the S&P 500 funds first, then the largest', () => {
  const html = D.fundsTable(FUNDS).html;
  const order = [...html.matchAll(/data-eh-fund="([^"]+)"/g)].map((m) => m[1]);
  assert.equal(order[0], 'SPY');
  assert.deepEqual(order.slice(1), ['QQQ', 'ARKK', 'FBCG']);
  assert.match(html, /class="eh-pin"/);
  const holders = [...D.stockHtml(NVDA).html.matchAll(/data-eh-fund="([^"]+)"/g)].map((m) => m[1]);
  assert.equal(holders[0], 'SPY');
});

test('until a month of files is kept, the boards say they compare each fund\'s last two files', () => {
  assert.equal(HEAD.boards_window, 'last');
  const html = D.boardHtml(HEAD.active_bought, 'active', HEAD.boards_window);
  assert.match(html, /newest holdings file against its previous one/);
  assert.match(html, /Active funds, last files/);
  const order = [...html.matchAll(/data-eh-stock="([^"]+)"/g)].map((m) => m[1]);
  assert.deepEqual(order, ['ROKU', 'TSLA', 'NVDA']);                        // largest buying first
  assert.match(D.activeFundsHtml(HEAD), /Bought, last file/);
  assert.match(D.newHtml(HEAD), /data-eh-stock="ROKU"/);
  const month = D.boardHtml(HEAD.active_bought, 'active', 'month');
  assert.match(month, /Active funds, month/);
});

test('a fund shows what it added, cut, opened and sold out, beyond its own flows', () => {
  const html = D.changesHtml(ARKK, 'last');
  for (const t of ['ROKU', 'COIN', 'TSLA', 'NVDA']) assert.ok(html.includes('data-eh-stock="' + t + '"'), t);
  assert.ok(html.includes('NVIDIA'));                                        // a sold-out line keeps its name
  assert.match(html, /Against its file of <b>Dec 14, 2026<\/b>/);
  assert.match(D.changesHtml(ARKK, 'm1'), /fills in as the history grows/);
  const tiles = D.fundTiles(ARKK);
  assert.match(tiles, /Shared with the S&amp;P 500|Shared with the S&P 500/);
  assert.match(tiles, /Since Dec 14, 2026/);
});

test('sector mix is drawn against the S&P 500, and holdings sort and filter', () => {
  const svg = D.mixSvg(ARKK);
  assert.match(svg, /^<svg/);
  assert.match(svg, /S&amp;P 500: /);
  assert.match(svg, /Consumer Cyclical/);
  const all = D.holdingsHtml(SPY);
  assert.equal(all.total, SPY.holdings.rows.length);
  const first = [...all.html.matchAll(/data-eh-stock="([^"]+)"/g)].map((m) => m[1]);
  assert.equal(first[0], 'NVDA');                                            // largest weight first
  const f = D.holdingsHtml(SPY, { filter: 'energy' });
  assert.equal(f.total, 1);
  assert.ok(f.html.includes('XOM'));
  const byName = D.holdingsHtml(SPY, { sort: 'name', dir: 1 });
  assert.ok(byName.html.indexOf('Apple') < byName.html.indexOf('Tesla'));
  assert.match(D.overlapHtml(ARKK), /data-eh-fund="SPY"/);
});

test('a stock page shows every fund holding it and what active funds did', () => {
  const s = D.stockHtml(NVDA);
  assert.equal(s.total, NVDA.rows.length);
  assert.match(s.html, /Funds holding it/);
  assert.match(s.html, /eh-tag">active/);
  const act = D.stockHtml(NVDA, { active: true });
  assert.ok(act.total < s.total && act.total > 0);
  assert.match(D.statusHtml(HEAD), /funds<\/b> and <b>/);
  assert.match(D.statusHtml(null), /could not be read/);
});
