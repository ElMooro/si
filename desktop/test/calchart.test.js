'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const C = require('../src/shared/calchart');
const { upcoming } = require('../src/main/watch');

test('the site copy of the calendar-to-chart map is the same as the app copy', () => {
  const a = fs.readFileSync(path.join(__dirname, '../src/shared/calchart.js'), 'utf8');
  const b = fs.readFileSync(path.join(__dirname, '../../jh-calchart.js'), 'utf8');
  assert.strictEqual(a, b, 'edit jh-calchart.js and desktop/src/shared/calchart.js together');
});

test('US releases open their official series', () => {
  const us = (title) => C.chartFor({ title, country: 'US', type: 'ECON' }).s;
  assert.strictEqual(us('CPI (Nov)'), 'FRED:CPIAUCSL');
  assert.strictEqual(us('Core CPI (Nov)'), 'FRED:CPILFESL');
  assert.strictEqual(us('Core Inflation Rate YoY (Nov)'), 'FRED:CPILFESL');
  assert.strictEqual(us('Non Farm Payrolls (Dec)'), 'FRED:PAYEMS');
  assert.strictEqual(us('Unemployment Rate (Dec)'), 'FRED:UNRATE');
  assert.strictEqual(us('Initial Jobless Claims (Dec/12)'), 'FRED:ICSA');
  assert.strictEqual(us('Continuing Jobless Claims (Nov/28)'), 'FRED:CCSA');
  assert.strictEqual(us('Retail Sales Control Group MoM (Nov)'), 'FRED:RSAFS');
  assert.strictEqual(us('Producer Price Index MoM (Nov)'), 'FRED:PPIFIS');
  assert.strictEqual(us('Housing Starts (Nov)'), 'FRED:HOUST');
  assert.strictEqual(us('Fed Interest Rate Decision'), 'FRED:DFF');
  assert.strictEqual(us('Fed Williams Speech'), 'FRED:DFF');
  assert.strictEqual(us('EIA Crude Oil Stocks Change (Dec/11)'), 'FRED:DCOILWTICO');
  assert.strictEqual(us('10-Year Note Auction'), 'FRED:DGS10');
  assert.strictEqual(us('30-Year Bond Auction'), 'FRED:DGS30');
  assert.strictEqual(us('CFTC S&P 500 speculative net positions'), 'SPX');
  assert.strictEqual(us('Something new'), 'SPX');
});

test('abroad: a rate decision opens the currency, any other release the country fund', () => {
  assert.deepStrictEqual(C.chartFor({ event: 'BoE Interest Rate Decision', country: 'UK' }), { s: 'FRED:DEXUSUK', what: 'the pound' });
  assert.strictEqual(C.chartFor({ event: 'BoJ Interest Rate Decision', country: 'Japan' }).s, 'FRED:DEXJPUS');
  assert.strictEqual(C.chartFor({ event: 'Inflation Rate YoY (Nov)', country: 'Japan' }).s, 'EWJ');
  assert.strictEqual(C.chartFor({ event: 'ZEW Economic Sentiment Index (Dec)', country: 'Germany' }).s, 'EWG');
  assert.strictEqual(C.chartFor({ title: 'Retail Sales YoY (Nov)', country: 'China', type: 'ECON' }).s, 'FXI');
  assert.strictEqual(C.chartFor({ title: 'CFTC JPY speculative net positions', country: 'Japan', type: 'ECON' }).s, 'FRED:DEXJPUS');
  assert.strictEqual(C.chartFor({ event: 'Something', country: 'Atlantis' }), null);
});

test('catalysts: a ticker opens the stock, the rest open what they move', () => {
  assert.strictEqual(C.chartFor({ type: 'EARNINGS', ticker: 'NVDA', title: 'NVDA earnings' }).s, 'NVDA');
  assert.strictEqual(C.chartFor({ type: 'FOMC', title: 'FOMC Statement' }).s, 'FRED:DFF');
  assert.strictEqual(C.chartFor({ type: 'OPEX', title: 'Monthly options expiration' }).s, 'SPX');
  assert.strictEqual(C.chartFor({ type: 'VIX_EXPIRY', title: 'VIX expiration' }).s, 'VIX');
  assert.strictEqual(C.chartHref({ type: 'EARNINGS', ticker: 'BRK.B' }), '/chart.html#s=BRK.B');
  assert.strictEqual(C.chartHref(null), '');
});

test('Coming up carries what to chart for each release', () => {
  const now = Date.UTC(2026, 11, 12, 12);
  const doc = { events: [
    { date: '2026-12-16', time: '13:30', type: 'ECON', title: 'Retail Sales MoM (Nov)', subtitle: 'US · consensus 0% · previous 0.2%', country: 'US', impact: 'HIGH' },
    { date: '2026-12-17', time: '19:00', type: 'FOMC', title: 'FOMC Statement', impact: 'HIGH' },
  ] };
  const up = upcoming(doc, now, { scope: 'us' });
  assert.deepStrictEqual(up.map(e => e.chart), ['FRED:RSAFS', 'FRED:DFF']);
  assert.strictEqual(up[0].chartWhat, 'retail sales');
});
