'use strict';
// New issues (jh-new-issues.js on new-issues.html), from justhodl-new-issues (SEC term sheets of S&P 500 companies outside finance).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const N = require(path.join(R, 'jh-new-issues.js'));
const PAGE = fs.readFileSync(path.join(R, 'new-issues.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const weeks = [];
for (let i = 0; i < 120; i++) { const d = new Date(Date.UTC(2024, 0, 1) + i * 7 * 86400000).toISOString().slice(0, 10); weeks.push([d, 10 + (i % 7), 5]); }
const DOC = {
  generated_at: '2026-12-30T06:30:00+00:00',
  summary: { deals_30d: 12, amount_30d: 18.4e9, median_spread_30d: 82, last_week: ['2026-12-28', 3, 2], avg_same_month: 6.5 },
  weekly: { rows: weeks },
  yearly: { rows: [[2024, 620, null, false], [2025, 700, 12.9, false], [2026, 540, -8.2, true]] },
  deals: [{ date: '2026-12-15', t: 'AAPL', name: 'Apple Inc.', sector: 'Information Technology', form: 'FWP', amount: 1.25e9, tranches: [{ coupon: 4.2, due: 2031 }, { coupon: 4.85, due: 2036 }], spread_bp: 45, yield: 4.236, ratings: 'Aaa / AA+', floating: false, link: 'https://www.sec.gov/Archives/edgar/data/320193/x.txt' },
    { date: '2026-12-10', t: 'DUK', name: 'Duke Energy', sector: 'Utilities', form: 'FWP', amount: null, tranches: [], spread_bp: null, yield: null, ratings: null, floating: true, link: null }],
  sectors: { weeks: Array.from({ length: 26 }, (_, i) => '2026-07-' + String(i + 1).padStart(2, '0')), rows: [['Utilities', Array(26).fill(1), 26], ['Information Technology', [3].concat(Array(25).fill(0)), 3]] },
  issuers: { rows: [['DUK', 'Duke Energy', 'Utilities', 14], ['AAPL', 'Apple Inc.', 'Information Technology', 3]] },
  coverage: { members_kept: 430, sheets_read: 40 },
};

test('deals show size, notes, spread, yield, ratings and the SEC filing', () => {
  const h = N.dealsHtml(DOC);
  assert.match(h, /\$1\.25B/);
  assert.match(h, /4\.20% 2031, 4\.85% 2036/);
  assert.match(h, /\+45 bp/);
  assert.match(h, /4\.236%/);
  assert.match(h, /Aaa \/ AA\+/);
  assert.match(h, /href='https:\/\/www\.sec\.gov\/Archives\/edgar\/data\/320193\/x\.txt'/);
  assert.match(h, /floating/);
  assert.ok(h.indexOf("data-ni-t='AAPL'") < h.indexOf("data-ni-t='DUK'"));
});

test('months add up the weeks and draw a bar a month with the 12-month average', () => {
  const m = N.months(DOC);
  assert.equal(m.reduce((a, r) => a + r[1], 0), weeks.reduce((a, r) => a + r[1], 0));
  const s = N.monthsSvg(DOC, 1000);
  assert.equal((s.match(/data-ni-month=/g) || []).length, m.length);
  assert.match(s, /data-ni-avg='1'/);
  assert.match(s, /month so far/);
});

test('years, the sector heat map, the busiest issuers and the read', () => {
  const y = N.yearsHtml(DOC);
  assert.ok(y.indexOf('2026') < y.indexOf('2024'));
  assert.match(y, /so far, against the same weeks/);
  assert.match(N.heatHtml(DOC), /Utilities/);
  const i = N.issuersHtml(DOC);
  assert.ok(i.indexOf('DUK') < i.indexOf('AAPL'));
  const t = N.readLine(DOC);
  assert.match(t, /12 bond deals/);
  assert.match(t, /\$18\.4B/);
  assert.match(t, /82 bp over Treasuries/);
  assert.match(t, /2026 so far has 8\.2% fewer deal filings than the same weeks of 2025/);
  assert.match(N.tiles(DOC), /usual for the month 6\.5/);
});

test('the page and GO commands are wired', () => {
  for (const id of ['s-deals', 's-months', 's-years', 's-heat', 's-issuers', 'ni-tip']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /jh-primary-engine" content="justhodl-new-issues"/);
  for (const id of ['NIM', 'NI']) assert.ok(GO.includes('id: "' + id + '"'), id);
});
