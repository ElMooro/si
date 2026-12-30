'use strict';
// Every table to a spreadsheet (jh-table-export.js, loaded on every page by jh-engine-pages.js).
const test = require('node:test');
const assert = require('node:assert/strict');
const path = require('node:path');
const X = require(path.join(__dirname, '..', 'jh-table-export.js'));

test('figures stay as written; text that looks like a formula is made plain', () => {
  assert.equal(X.csvCell('+5.2%'), '+5.2%');
  assert.equal(X.csvCell('-1,234'), '"-1,234"');
  assert.equal(X.csvCell('=HYPERLINK("x")'), '"\'=HYPERLINK(""x"")"');
  assert.equal(X.csvCell('@SUM(A1)'), "'@SUM(A1)");
  assert.equal(X.csvCell('Coca-Cola, Inc.'), '"Coca-Cola, Inc."');
});

test('rows become CSV lines and tab-separated text for pasting', () => {
  const rs = [['Company', 'Yield'], ['KO', '2.9%'], ['SPY', '1.1%']];
  assert.equal(X.toCsv(rs), 'Company,Yield\r\nKO,2.9%\r\nSPY,1.1%');
  assert.equal(X.toTsv(rs), 'Company\tYield\nKO\t2.9%\nSPY\t1.1%');
});

test('the file is named after the page, the table and the day', () => {
  globalThis.location = { pathname: '/dividend-book.html' };
  const n = X.fileName('Every payer');
  assert.match(n, /^justhodl-dividend-book-every-payer-\d{4}-\d{2}-\d{2}\.csv$/);
});
