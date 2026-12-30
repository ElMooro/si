'use strict';
// Ways to invest (jh-ways-in.js on ways-in.html), from justhodl-ways-in. Khalid, 2026-12-30: "i can type in CCC andnit would give me
// all the different etfs, stocks and ways to invest in that".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const W = require(path.join(R, 'jh-ways-in.js'));
const PAGE = fs.readFileSync(path.join(R, 'ways-in.html'), 'utf8');

const DOC = { things: [{ id: 'ccc', n: 'CCC-rated junk bonds', c: 'Bonds', a: ['CCC', 'Caa', 'distressed bonds'] }, { id: 'gold', n: 'Gold', c: 'Commodities', a: ['gold bullion', 'XAU'] },
  { id: 'goldminers', n: 'Gold miners', c: 'Sectors and industries', a: ['gold stocks', 'gold mining'] }, { id: 'semis', n: 'Chip makers (semiconductors)', c: 'Sectors and industries', a: ['chips', 'semiconductors', 'chip stocks'] }],
fund_cols: ['t', 'n', 'k', 'fee', 'yld', 'aum', 'dv', 'mult', 'in'], funds: [['XCCC', 'BondBloxx CCC Rated USD High Yield Corporate Bond ETF', 'ETF', 0.4, 11.8, 1.6e8, 9e6, 1, ['ccc']], ['GLD', 'SPDR Gold Shares', 'ETF', 0.4, null, 1e11, 3e9, 1, ['gold']]],
stock_cols: ['t', 'n', 'cap', 'ind'], stocks: [['SPCX', 'Space Exploration Technologies Corp.', 2e12, 'Aerospace & Defense'], ['CCC', 'CCC Intelligent Solutions Holdings Inc.', 4.6e9, 'Software'], ['GOLD', 'Gold.com, Inc.', 1e9, 'Retail']],
private: [{ n: 'OpenAI', k: 54, v: 2e9, f: [['RVI', 'Robinhood Ventures Fund I', 'CEF', 11, 4]] }] };
const ix = W.index(DOC), first = q => { const r = W.search(ix, q)[0]; return r && r.kind + ':' + r.id; };

test('CCC means the junk rating first and the listed company second', () => {
  const r = W.search(ix, 'CCC');
  assert.deepEqual(r.slice(0, 2).map(x => x.kind + ':' + x.id), ['thing:ccc', 'stock:CCC']);
  assert.ok(r[1].score >= 88, 'the page offers the second meaning');
});

test('plain words, tickers, nicknames and private companies all find their place', () => {
  assert.equal(first('gold'), 'thing:gold');
  assert.equal(first('gold stocks'), 'thing:goldminers');
  assert.equal(first('semiconductor'), 'thing:semis');
  assert.equal(first('chip makers'), 'thing:semis');
  assert.equal(first('GLD'), 'fund:GLD');
  assert.equal(first('xccc'), 'fund:XCCC');
  assert.equal(first('SpaceX'), 'stock:SPCX');
  assert.equal(first('space exploration'), 'stock:SPCX');
  assert.equal(first('openai'), 'private:OpenAI');
  assert.equal(first('zzzz'), undefined);
  assert.deepEqual(W.search(ix, '  '), []);
});

test('the history draws growth, the change on a year and the spread', () => {
  const h = []; for (let i = 0; i < 40; i++) h.push([(1996 + Math.floor(i / 12)) + '-' + String(i % 12 + 1).padStart(2, '0'), 100 * Math.pow(1.01, i)]);
  assert.match(W.histSvg(h, 'level'), /data-first='1996-01' data-last='1999-04'/);
  const y = W.histSvg(h, 'yoy'); assert.equal((y.match(/<rect /g) || []).length, 28); assert.match(y, /data-first='1997-01'/);
  assert.ok(Math.abs(W.histPts(h, 'yoy')[0][1] - 12.68) < 0.01);
  assert.match(W.histSvg(h, 'spread', { spread_hist: [['2026-10', 1200], ['2026-11', 1300], ['2026-12', 1339]] }), /data-wi-hist='spread'/);
});

test('a page never calls a rule proven when it only made more by luck', () => {
  const rec = { rules: [{ id: 'steadyup', late: { cagr: 16.2, worst: -44, t_sp: 0.8 } }, { id: 'dip', late: { cagr: 9.5, worst: -28, t_sp: -0.6 } }], ref: [{ id: 'sp500', late: { cagr: 13.6, worst: -23.9 } }], chosen: { name: 'x' } };
  assert.match(W.verdict(rec, 'steadyup'), /16\.2% a year against 13\.6% .* deepest fall of 44% against 24%\. That gap could be luck\./);
  assert.match(W.verdict(rec, 'dip'), /So the S&P 500 was the better deal/);
  assert.match(W.scanSay({ record: rec, rows: [{ up: true }, { up: false }] }), /^<b>No way of picking markets tested here beat simply holding the S&P 500/);
});

test('geared and inverse funds, option sellers and borrowers are named as such', () => {
  assert.equal(W.kindOf({ k: 'ETF', mult: 3 }), 'UP'); assert.equal(W.kindOf({ k: 'ETF', mult: -1 }), 'DOWN'); assert.equal(W.kindOf({ k: 'CEF', mult: 1 }), 'CEF');
  assert.match(W.flags({ flags: 'ot', borrow: 28, mult: 1 }), /sells options.*ends on a date.*borrows 28%/);
  assert.equal(W.money(1.6e8), '$160M'); assert.equal(W.money(null), '–');
});

test('the page has its places and starts itself', () => {
  for (const id of ['wi-q', 'wi-drop', 'wi-try', 's-answer', 'wi-best', 'wi-hist', 'wi-alts', 's-ways', 'wi-map', 'wi-table', 's-scan', 'wi-lists', 'wi-heat', 's-board', 's-record', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /jh-primary-engine" content="justhodl-ways-in"/);
  assert.match(PAGE, /JHWaysIn\.mount\(window\)/);
  assert.equal((PAGE.match(/data-jh-sec="/g) || []).length, 6);
});
