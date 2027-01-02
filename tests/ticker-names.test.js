// data.html turns every ticker of his TradingView lists into its real name, searchable both ways (2026-12-26).
const test = require('node:test'), assert = require('node:assert/strict'), fs = require('fs'), path = require('path');
const ROOT = path.join(__dirname, '..'), api = require('../jh-ticker-names.js');
const DOC = { n: 6, from: ['TradingView', 'Its publisher', 'Spelled out from its parts', 'Worked out from its code', 'Looked up by hand'], kinds: ['Index', 'Economic figure', 'Fund or ETF', 'Formula'], places: [['S&P Dow Jones Indices', ''], ['TradingView economic data', 'Germany'], ['NYSE Arca / American', 'United States'], ['', '']], why: ['An index sold by its publisher'],
  rows: [['SP:SPX', 'S&P 500', 0, 0, 0, ['ISIN US78378X1072'], 1, '', 14], ['ECONOMICS:DECIR', 'Germany Core Inflation Rate', 0, 1, 1, ['FRED CPGRLE01DEM659N'], 1, '', 5], ['AMEX:VOO', 'Vanguard S&P 500 ETF', 0, 2, 2, ['Yahoo VOO'], 1, '', 6],
    ['NASDAQ:NQBUY', '', -1, 0, 0, [], 0, 0, 1], ['AMEX:SPX', '<b>Odd</b>', 1, 2, 2, [], 1, 'closest stand-in: XYZ', 1], ['TVC:DE10Y-TVC:US10Y', '=Germany 10 Year - United States 10 Year', 2, 3, 3, [], 1, '', 1]] };
const rows = api.open(DOC), hits = (...a) => api.find(rows, ...a).map((r) => r.t);

test('a ticker finds its row first, a name finds its ticker, accents and case do not matter', () => {
  assert.equal(hits('spx')[0], 'SP:SPX'); assert.equal(hits('AMEX:SPX')[0], 'AMEX:SPX'); assert.deepEqual(hits('core inflation germany'), ['ECONOMICS:DECIR']);
  assert.deepEqual(hits('cpgrle01'), ['ECONOMICS:DECIR']); assert.deepEqual(hits('nothing like it'), []); assert.equal(hits('')[0], 'SP:SPX');
  assert.equal(hits('s&p 500')[0], 'SP:SPX');
});
test('the filters keep live, blank and unnamed tickers and one kind', () => {
  assert.deepEqual(hits('', 'blank'), ['NASDAQ:NQBUY']); assert.deepEqual(hits('', 'unnamed'), ['NASDAQ:NQBUY']); assert.equal(hits('', 'live').length, 5); assert.deepEqual(hits('', 'all', 'Economic figure'), ['ECONOMICS:DECIR']);
});
test('a row shows the name, a copy button and where to look; a ticker with no name says so and offers no copy', () => {
  assert.match(api.row(rows[0]), /data-copy="S&amp;P 500"/); assert.match(api.row(rows[1]), /data-copy="CPGRLE01DEM659N"/); assert.match(api.row(rows[1]), /Germany/);
  assert.match(api.row(rows[3]), /No name found/); assert.match(api.row(rows[3]), /sold by its publisher/); assert.ok(!/Copy name/.test(api.row(rows[3])));
  assert.ok(!/<b>Odd/.test(api.row(rows[4]))); assert.match(api.row(rows[4]), /Closest stand-in: XYZ/);
});
test('the download opens in a spreadsheet and starts no formula', () => {
  const t = api.csv(rows).split('\r\n'); assert.equal(t.length, 7); assert.ok(t[6].includes('"\'=Germany')); assert.ok(t[4].includes('No name found'));
});
test('data.html carries the section and its file', () => {
  const html = fs.readFileSync(path.join(ROOT, 'data.html'), 'utf8');
  assert.match(html, /<section id="jh-ticker-names"/); assert.match(html, /<script src="\/jh-ticker-names\.js" defer>/);
});
