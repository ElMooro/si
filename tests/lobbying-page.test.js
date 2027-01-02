'use strict';
// Lobbying spend (jh-lobbying.js on lobbying-spend.html), from justhodl-lobbying (lda.gov Lobbying Disclosure Act filings).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const L = require(path.join(R, 'jh-lobbying.js'));
const PAGE = fs.readFileSync(path.join(R, 'lobbying-spend.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const XOM = { t: 'XOM', n: 'Exxon Mobil Corporation', sector: 'Energy', spend: 9400000, prev: 11000000, chg_pct: -14.5, in_house: 8000000, outside_paid: 200000, ytd: 0,
  years: [[2024, 11000000], [2025, 9400000]], quarters: [[2025, 'Q1', 2840000], [2025, 'Q2', 2000000]], firms: [['AKIN GUMP', 200000]], issues: [['Taxes', 12]] };
const META = Object.assign({}, XOM, { t: 'META', n: 'Meta Platforms', sector: 'Technology', spend: 24000000, prev: 19000000, chg_pct: 26.3, firms: [], issues: [] });
const DOC = { members: 503, window: ['2025-Q4', '2026-Q1', '2026-Q2', '2026-Q3'], window_before: ['2024-Q4', '2025-Q1', '2025-Q2', '2025-Q3'], generated_at: '2026-12-31T07:00:00+00:00', totals: [[2024, 600000000, 300, 4], [2025, 650000000, 310, 4], [2026, 10000000, 20, 3]],
  top: [META, XOM], companies: [META, XOM], risers: [META], fallers: [XOM], sectors: [['Technology', 24000000, 1], ['Energy', 9400000, 1]],
  coverage: { with_spend: 2, quarters_by_year: [[2024, 4], [2025, 4], [2026, 3]] }, read: 'x' };

test('tiles: the S&P 500 total with the change, companies, the biggest spender and years read', () => {
  const t = L.tiles(DOC);
  assert.match(t, /S&amp;P 500 lobbying, 2025-Q4 to 2026-Q3/); assert.match(t, /\$33\.4M/); assert.match(t, /\+11%/); assert.match(t, /2 <small>of 503/); assert.match(t, /Meta Platforms/); assert.match(t, /2 <small>since 2008/);
});

test('spenders table: biggest first, search by ticker or name, a press opens the company', () => {
  const h = L.topHtml(DOC, '', 'XOM');
  assert.ok(h.indexOf('Meta Platforms') < h.indexOf('Exxon'));
  assert.match(h, /<tr data-lb-t='XOM' class='sel'>/);
  assert.match(L.topHtml(DOC, 'exx', ''), /Exxon/); assert.doesNotMatch(L.topHtml(DOC, 'exx', ''), /Meta/);
  assert.match(L.topHtml(DOC, 'zzz', ''), /No company found/);
  assert.equal((L.quartersSvg(XOM, 900).match(/data-lb-q=/g) || []).length, 2);
  assert.match(L.firmsHtml(XOM), /AKIN GUMP/); assert.match(L.issuesHtml(META), /None reported/);
  assert.match(L.coYearsHtml(XOM), /2025<\/td><td>\$9\.4M<\/td><td><span class='dn'>-15%/);
});

test('years: a year not read for every member is drawn hollow and gets no change', () => {
  const s = L.historySvg(DOC, 900);
  assert.equal((s.match(/data-lb-y=/g) || []).length, 3);
  assert.match(s, /3 of 4 quarters read so far/);
  const y = L.yearsHtml(DOC);
  assert.ok(y.indexOf('>2026<') < y.indexOf('>2024<'));
  assert.match(L.sectorsHtml(DOC), /Technology/);
  assert.match(L.moversHtml(DOC.risers, 'Raised the most'), /\+26%/);
  assert.equal(L.usd(1234567890), '$1.23B');
});

test('the page and GO command are wired', () => {
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-lobbying">/);
  for (const id of ['s-top', 's-company', 's-movers', 's-years', 's-sectors', 's-method']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.ok(PAGE.indexOf('jh-lobbying.js') < PAGE.indexOf('jh-nav-drawer.js'));
  assert.match(GO, /id: "LOBSP"[^\n]*href: "\/lobbying-spend\.html"/);
});
