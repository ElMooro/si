'use strict';
// Dividend book (jh-dividend-book.js on dividend-book.html), from justhodl-dividend-book.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const D = require(path.join(R, 'jh-dividend-book.js'));
const PAGE = fs.readFileSync(path.join(R, 'dividend-book.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const ROWS = [{ t: 'SPY', name: 'S&P 500 (SPDR S&P 500 ETF)', bench: true, price: 690, yield: 1.1, fwd_yield: 1.15, g5: 5.2, streak: 3 },
  { t: 'KO', name: 'Coca-Cola', price: 70, yield: 2.9, fwd_yield: 3.0, g5: 4.6, g10: 4.4, streak: 30, raise_pct: 5.2, raise_month: 3, next: { ex: '2027-03-13', amount: 0.536, raise: 5.2 }, ddm: 61.3, ddm_vs_price: -12.4, implied_g: 6.9, cuts: 0 }];

test('the board puts the S&P 500 fund first and shows the forecast, the model and the assumed growth', () => {
  const h = D.boardHtml(ROWS);
  assert.ok(h.indexOf("data-dv-t='SPY'") < h.indexOf("data-dv-t='KO'"));
  assert.match(h, /class='pick bench'/);
  assert.match(h, /\+5\.2% in Mar/);
  assert.match(h, /2027-03-13 · \$0\.536 <span class='up'>raise/);
  assert.match(h, /-12\.4%/);
  assert.match(h, /6\.9% a yr/);
});

test('the breadth chart draws raisers up and cutters down a bar a year', () => {
  const rows = [];
  for (let y = 1996; y <= 2025; y++) rows.push({ y, n: 380, raised: 260, cut: 12, raised_pct: 68.4, cut_pct: 3.2, median_ch: 6.1 });
  const s = D.breadthSvg(rows, 900);
  assert.equal((s.match(/data-dv-up=/g) || []).length, 30);
  assert.equal((s.match(/data-dv-cut=/g) || []).length, 30);
});

test('a company shows its dividends a year since 1996, cuts in red, and next year forecast', () => {
  const c = { t: 'KO', years: [[2008, 1.52, 8.6], [2009, 1.64, 7.9], [2010, 1.0, -39]], fwd: 2.1, ttm: 2.04, freq: 4, last: { ex: '2026-11-28', amount: 0.51 }, next: [{ ex: '2027-03-13', amount: 0.5365, raise: 5.2 }], specials: [] };
  const s = D.yearsSvg(c, 800);
  assert.equal((s.match(/data-dv-year=/g) || []).length, 4);
  assert.match(s, /#ff5c6c/);
  assert.match(D.companyHtml(c), /includes its usual \+5\.2% raise/);
});

test('the read gives the fund yield, the raise breadth and the model rate', () => {
  const t = D.readLine({ rows: ROWS, breadth: [{ y: 2025, n: 390, raised_pct: 66.2, cut_pct: 4.1, raised_chg: -2.0 }], rates: { rf: 4.4, erp: 4.3, stage_years: 5, long_run_g: 4 } });
  assert.match(t, /S&P 500 fund yields 1\.1%/);
  assert.match(t, /In 2025, 66\.2% of members raised/);
  assert.match(t, /raisers down 2\.0 points/);
  assert.match(t, /10-year Treasury 4\.4%/);
});

test('the calendar lists ex-dates and the page and GO commands are wired', () => {
  assert.match(D.calHtml([{ t: 'KO', ex: '2027-01-02', amount: 0.51, pay: '2027-01-20' }], { KO: 'Coca-Cola' }), /Coca-Cola[\s\S]*\$0\.510/);
  for (const id of ['s-board', 's-company', 's-cal', 's-breadth', 'dv-find', 'dv-more', 'dv-tip']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /jh-primary-engine" content="justhodl-dividend-book"/);
  for (const id of ['BDVD', 'DDM', 'EXDIV']) assert.ok(GO.includes('id: "' + id + '"'), id);
});
