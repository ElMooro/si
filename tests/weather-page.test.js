'use strict';
// Weather (jh-weather.js on weather.html), from justhodl-weather-book (NOAA CPC weighted degree days, Henry Hub via FRED).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const W = require(path.join(R, 'jh-weather.js'));
const PAGE = fs.readFileSync(path.join(R, 'weather.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const daily = [];
for (let i = 0; i < 120; i++) { const d = new Date(Date.UTC(2026, 8, 1) + i * 86400000).toISOString().slice(0, 10); daily.push([d, 10 + (i % 20), 12]); }
const DOC = { regions: [
  { r: 'CONUS', n: 'United States (lower 48)', gas: { last: '2026-12-29', week: { actual: 210, vs_normal: 12.4, vs_last_year: 5.1 }, month: { vs_normal: 8.0 }, season: { actual: 1300, vs_normal: 6.2, vs_last_year: -2.0 },
    next: { forecast: 180, vs_normal: -9.5, from: '2026-12-30', to: '2027-01-05' }, daily, months: [['2026-11', 400, 380, 5.3, 2.1], ['2026-12', 600, 560, 7.1, -1.0]],
    winters: [['2023/24', 3000, 3200, -6.3, null], ['2024/25', 3300, 3150, 4.8, null], ['2025/26', 3100, 3150, -1.6, null], ['2026/27', 1300, 1224, 6.2, '2026-12-29']] },
    cdd: { week: { actual: 2, vs_normal: -20 }, daily, months: [] } },
  { r: '1', n: 'New England', gas: { week: { actual: 300, vs_normal: 20 }, season: {} } }],
  gas_price_link: { n: 140, corr: 0.21, cold_n: 30, cold_up: 63, cold_avg: 4.1, warm_n: 28, warm_up: 39, warm_avg: -3.2, all_up: 50, all_avg: 0.4 }, forecast_read: true };

test('the board puts the lower 48 first and colors colder blue', () => {
  const h = W.boardHtml(DOC, 'gas');
  assert.ok(h.indexOf("data-wx-r='CONUS'") < h.indexOf("data-wx-r='1'"));
  assert.match(h, /class='cold'>\+12\.4%/);
  assert.match(h, /class='warm'>-9\.5%/);
});

test('the daily chart draws a bar a day and the normal line; winters mark this one', () => {
  const s = W.dailySvg(DOC.regions[0].gas, 'gas', 900);
  assert.equal((s.match(/data-wx-day=/g) || []).length, 120);
  assert.match(s, /data-wx-normal='1'/);
  const w = W.wintersSvg(DOC.regions[0].gas, 900);
  assert.equal((w.match(/data-wx-winter=/g) || []).length, 4);
  assert.match(w, /so far, to 2026-12-29/);
});

test('the read gives the week, the season, the forecast and the gas record', () => {
  const t = W.readLine(DOC);
  assert.match(t, /12\.4% colder than normal/);
  assert.match(t, /winter runs 6\.2% colder than normal and 2\.0% warmer than last year/);
  assert.match(t, /9\.5% warmer than normal/);
  assert.match(t, /rise 63% of the time \(\+4\.1% on average\), against 50%/);
  assert.match(W.linkHtml(DOC.gas_price_link), /isn&#39;t a forecast|isn't a forecast/);
});

test('the page and GO commands are wired', () => {
  for (const id of ['s-now', 's-daily', 's-winters', 's-months', 's-gas', 'wx-tip']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /jh-primary-engine" content="justhodl-weather-book"/);
  for (const id of ['WETR', 'HDD']) assert.ok(GO.includes('id: "' + id + '"'), id);
});
