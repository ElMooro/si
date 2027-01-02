'use strict';
// Emissions (jh-emissions.js on emissions.html), from justhodl-emissions-book (EPA greenhouse gas reporting program).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const R = path.join(__dirname, '..');
const E = require(path.join(R, 'jh-emissions.js'));
const PAGE = fs.readFileSync(path.join(R, 'emissions.html'), 'utf8');
const GO = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8');

const DOC = { latest_year: 2023, generated_at: '2026-12-30T15:00:00+00:00',
  history: [[2010, 3.3e9, null], [2022, 2.6e9, -2.0], [2023, 2.5e9, -3.8]],
  sectors: { names: ['Power Plants', 'Petroleum and Natural Gas Systems'], rows: [[2010, 2.3e9, 2.0e8], [2022, 1.6e9, 3.0e8], [2023, 1.5e9, 3.0e8]] },
  companies: [['SO', 'Southern Company', 'Utilities', 9.0e7, -5.2, 40, 1.3e8, -30.8], ['XOM', 'Exxon Mobil', 'Energy', 8.0e7, 1.1, 30, 8.5e7, -5.9]],
  company_years: { SO: [[2010, 1.3e8], [2022, 9.5e7], [2023, 9.0e7]] },
  owners: [['SOUTHERN CO', 9.0e7]], sites: [['Plant Scherer', 'GA', 'SOUTHERN CO (75%)', 1.8e7, 'Power Plants']],
  coverage: { years: [2010, 2022, 2023], sites_latest: 8000, sp500_matched: 120 } };

test('tiles: total, change on a year, change since 2010, S&P share, largest emitter', () => {
  const t = E.tiles(DOC);
  assert.match(t, /2500 Mt/); assert.match(t, /-3\.8%/); assert.match(t, /-24\.2%/); assert.match(t, /7%/); assert.match(t, /Southern Company/);
});

test('sectors stack a bar a year; years newest first', () => {
  const s = E.sectorSvg(DOC, 1000);
  assert.equal((s.match(/data-es-y='2023'/g) || []).length, 2);
  assert.match(s, /Petroleum and Natural Gas Systems/);
  const y = E.yearsHtml(DOC);
  assert.ok(y.indexOf('>2023<') < y.indexOf('>2010<'));
});

test('companies largest first with trend; owners and sites', () => {
  const c = E.companiesHtml(DOC);
  assert.ok(c.indexOf("data-es-t='SO'") < c.indexOf("data-es-t='XOM'"));
  assert.match(c, /class='es-spark'/);
  assert.match(c, /-30\.8%/);
  assert.match(E.ownersHtml(DOC), /SOUTHERN CO/);
  assert.match(E.sitesHtml(DOC), /Plant Scherer/);
});

test('the page and GO commands are wired', () => {
  for (const id of ['s-sectors', 's-companies', 's-owners', 's-sites', 'es-tip']) assert.ok(PAGE.includes('id="' + id + '"'), id);
  assert.match(PAGE, /jh-primary-engine" content="justhodl-emissions-book"/);
  for (const id of ['ESG', 'GHG']) assert.ok(GO.includes('id: "' + id + '"'), id);
});
