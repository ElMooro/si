'use strict';
// Company book (jh-company-book.js on company-book.html), from justhodl-company-book.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const C = require(path.join(R, 'jh-company-book.js'));
const PAGE = fs.readFileSync(path.join(R, 'company-book.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const Y = (y, items) => ({ y, p: 'FY', items, total: Object.values(items).reduce((a, b) => a + b, 0) });

test('lines come in the newest year\'s order of size, older lines after', () => {
  const rows = [Y(2024, { Old: 5, iPhone: 50 }), Y(2025, { Mac: 30, iPhone: 60 })];
  assert.deepEqual(C.lineOrder(rows), ['iPhone', 'Mac', 'Old']);
});

test('the stacked chart draws one piece a line a year, and shares add to the period', () => {
  const rows = [Y(2024, { A: 10, B: 30 }), Y(2025, { A: 20, B: 20 })];
  const svg = C.stackSvg(rows, ['A', 'B'], r => 'FY' + r.y, 'share', 600);
  assert.equal((svg.match(/data-cb-seg=/g) || []).length, 4);
  assert.match(svg, /FY2025 · A: \$20 \(50\.0%\)/);
  const t = C.lineTable(rows, [{}, { A: 100, B: -33.3 }], ['A', 'B']);
  assert.match(t, /\+100\.0%/);
  assert.match(t, /-33\.3%/);
});

test('money reads in thousands, millions, billions and trillions', () => {
  assert.equal(C.money(254098000000), '$254B');
  assert.equal(C.money(22467309), '$22.5M');
  assert.equal(C.money(4.99e12), '$4.99T');
  assert.equal(C.money(null), '–');
});

test('the S&P 500 by region puts the United States first and shows the change in share', () => {
  const doc = { region_labels: { us: 'United States and Canada', china: 'Greater China', europe: 'Europe', japan: 'Japan', asia: 'Asia', latam: 'Latin America', other: 'Other' },
    regions: [{ y: 2024, n: 300, share: { us: 60, china: 8, europe: 22, other: 10 } }, { y: 2025, n: 320, share: { us: 61.5, china: 7, europe: 21.5, other: 10 }, same: { n: 290, change: { us: 1.5, china: -1 } } }] };
  const t = C.regionTable(doc);
  assert.ok(t.indexOf('United States and Canada') < t.indexOf('Greater China'));
  assert.match(t, /\+1\.5 pts/);
  assert.match(C.headline(doc, null), /61\.5% in the United States and Canada in fiscal 2025 \(up 1\.5 points on a year for the same companies/);
});

test('listings show the price where filed, the range where not', () => {
  const h = C.ipoHtml([{ date: '2027-01-05', name: 'New Co', t: 'NEW', range: '18-20' }, { date: '2026-12-01', name: 'Old', t: 'OLD', price: 10, size: 1e8, link: 'https://www.sec.gov/a', form: 'S-1' }], true);
  assert.match(h, /18-20/);
  assert.match(h, /\$10\.00/);
  assert.match(h, /\$100M/);
});

test('the page, its sections and the GO commands are wired', () => {
  for (const id of ['s-sp', 's-company', 's-lines', 's-geo', 's-mgmt', 's-pay', 's-ceo', 's-ipo', 'cb-tip', 'cb-pick']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /jh-primary-engine" content="justhodl-company-book"/);
  assert.match(PAGE, /JHCompanyBook\.mount\(window\)/);
  for (const id of ['PGEO', 'SEG', 'MGMT', 'IPO']) assert.ok(GO.includes('id: "' + id + '"') && GO.includes('/company-book.html#'), id);
});
