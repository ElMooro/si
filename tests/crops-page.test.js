'use strict';
// Crop book (jh-crops.js on crops.html), from justhodl-crop-book (USDA PSD + IMF prices through FRED).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const C = require(path.join(R, 'jh-crops.js'));
const PAGE = fs.readFileSync(path.join(R, 'crops.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const rows = [];
for (let y = 1990; y <= 2026; y++) rows.push({ y, prod: 1000 + y - 1990, use: 990 + y - 1990, stocks: 300, stocks_xc: 120 + (y % 5) * 10, stu: 30, stu_xc: 12 + (y % 5) * 2, price: 200 - (y % 5) * 12, gap: 10 });
const CROP = { k: 'corn', n: 'Corn', unit: 'million tonnes', years_label: '2026/27', updated: '2026-12', now: Object.assign({}, rows[rows.length - 1], { stu_chg: -0.8 }), rank: { stu_xc: 20 },
  rows, curve: { n: 30, slope_pct: -2.4, corr: -0.71 }, test: { low_n: 10, low_avg: 6.2, low_up: 70, other_n: 20, other_avg: -1.1, other_up: 45 },
  producers: [{ cc: 'US', n: 'United States', v: 400, share: 31, yoy: 2 }], us: [{ y: 2026, prod: 400, use: 320, exports: 70, stocks: 50, stu: 12.8 }] };

test('the board shows the tightness read and the price change', () => {
  const h = C.boardHtml([{ k: 'corn', n: 'Corn', unit: 'million tonnes', years: '2026/27', prod: 1250.5, prod_yoy: 2.1, use: 1240, use_yoy: 1.5, stu: 22.9, stu_xc: 12.1, stu_xc_chg: -0.6, rank_xc: 18, tight: 'tight', price: 205.3, price_at: '2026-11', price_yoy: -4.2 }]);
  assert.match(h, /data-cr-k='corn'/);
  assert.match(h, /tight/);
  assert.match(h, /18th pct/);
  assert.match(h, /-4\.2%/);
});

test('the stocks chart draws a bar a year since 1996 and the price line, and the curve a dot a year', () => {
  const s = C.stuSvg(CROP, 900);
  assert.equal((s.match(/data-cr-bar=/g) || []).length, 2026 - 1996 + 1);
  assert.match(s, /data-cr-price='1'/);
  assert.match(s, /USDA&#39;s projection/);
  assert.equal((C.curveSvg(CROP, 560).match(/data-cr-dot=/g) || []).length, 31);
});

test('the read says how tight it is and what the record shows, with its caveat', () => {
  const t = C.readLine(CROP);
  assert.match(t, /^Corn 2026\/27: USDA sees world stocks at/);
  assert.match(t, /down 0\.8 points with China/);
  assert.match(t, /tighter than 80% of years since 1996/);
  assert.match(t, /2\.4% lower \(correlation -0\.71\)/);
  assert.match(t, /USDA's revised numbers/);
});

test('revisions wait for a second month, then show the changes', () => {
  assert.match(C.revHtml({ revisions: [], usda_month: '2026-12' }), /next monthly report/);
  assert.match(C.revHtml({ revisions: [{ k: 'corn', y: 2026, prod: 10, use: -1, stocks: 5, stu: 0.42 }], board: [{ k: 'corn', n: 'Corn' }] }), /\+0\.4 pts/);
});

test('the page, its sections and the GO commands are wired', () => {
  for (const id of ['s-board', 's-crop', 's-sheet', 's-who', 's-us', 's-rev', 'cr-tip']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /jh-primary-engine" content="justhodl-crop-book"/);
  for (const id of ['CROP', 'WASDE']) assert.ok(GO.includes('id: "' + id + '"'), id);
  assert.ok(GO.includes('/crops.html'));
});
