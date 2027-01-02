'use strict';
// The rents and housing page (rents-housing.html + jh-rents-housing.js) against the engine's own dry run on the real
// sources: tests/fixtures/rents-housing.json.gz is justhodl-rents-housing's reading of 2026-12-07 (ops 7317) - the
// price index through October 2026 with no October 2025 index, the bureau's research rents ending 2025 Q3, Realtor.com's
// listings from mid-2016, the mortgage rate running on into the current month.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-rents-housing.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'rents-housing.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'rents-housing.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-rents-housing.js'), 'utf8');
const copy = () => JSON.parse(JSON.stringify(DOC));

test('figures read as figures: signed growth, plain shares, points, months and quarters by name', () => {
  assert.deepEqual([F.pct(2.9, 1), F.pct(-7.54, 1), F.pct(0, 1), F.pct(null)], ['+2.9%', '−7.5%', '0.0%', '–']);
  assert.deepEqual([F.share(33.29, 1), F.share(7.21, 2), F.share(undefined)], ['33.3%', '7.21%', '–'], 'a share or a rate carries no plus sign');
  assert.deepEqual([F.pts(-0.54), F.pts(0.5), F.pts(NaN)], ['−0.54', '+0.50', '–']);
  assert.deepEqual([F.monthName('2026-10'), F.quarterName('2025Q3'), F.monthName('x'), F.quarterName('2025-09')], ['October 2026', '2025 Q3', '–', '–']);
});

test('the glance tiles are the engine\'s own figures, four of them with where the figure stands', () => {
  const t = F.tiles(DOC);
  assert.deepEqual(t.map((x) => x[0]), ['Rent, on the year', 'Owners\' equivalent rent', 'Shelter less all prices', 'Rental vacancy', 'Homes for sale, on the year',
    'Listings with a price cut', 'Home values, on the year', '30-year mortgage rate']);
  assert.deepEqual(t.map((x) => x[1]), ['+2.9%', '+3.4%', '−0.54 pts', '7.6%', '+7.6%', '33.3%', '−1.5%', '7.21%']);
  assert.equal(t[0][2], 'three-month pace +2.5% · a year ago +3.1% · steady');
  assert.equal(t[2][2], 'shelter +3.4% against all items +4.0%');
  assert.equal(t[3][2], '2026 Q3 · a year before 7.1%');
  assert.equal(t[4][2], '1,183,520 listed · new listings −7.5% · pending −10.7%');
  assert.equal(t[5][2], 'a year ago 35.4% · 6th highest October of 11', 'a seasonal share is ranked among the same month of other years');
  assert.equal(t[6][2], 'Zillow\'s index · housing agency +2.3% · Case-Shiller +2.1%');
  assert.equal(t[7][2], 'a year ago 6.19% · week of 3 December 2026');
  assert.deepEqual(t.map((x) => x[3]), [30.9, 61.7, null, 46.7, null, null, null, 95.1]);
  assert.deepEqual([t[0][4], t[3][4], t[7][4]], ['higher than 31% of months since 1984', 'higher than 47% of quarters since 2000', 'higher than 95% of weeks since 2000']);
  const html = F.tilesHtml(DOC);
  assert.equal((html.match(/class="rh-tile"/g) || []).length, 8);
  assert.equal((html.match(/class="rh-meter"/g) || []).length, 4);
  assert.match(html, /<div class="rh-meter" role="img" aria-label="higher than 95% of weeks since 2000"><i style="left:95\.1%"><\/i><\/div>/);
  assert.equal(F.meterHtml(null, 'x'), '');
  assert.match(F.meterHtml(140, 'x'), /left:100\.0%/, 'a marker never leaves its track');
  // a block the reading does not hold is a dash, never a zero
  const bare = copy();
  bare.housing.listings = {};
  bare.rents.vacancy = null;
  const b = F.tiles(bare);
  assert.deepEqual([b[3][1], b[4][1], b[5][1]], ['–', '–', '–']);
});

test('the status line names the month, the bridged base and a stale reading', () => {
  const s = F.statusHtml(DOC);
  assert.match(s, /^<b>October 2026<\/b> is the newest month of the price index\. Rent \+2\.9% on the year, on a bridged base/);
  assert.match(s, /The bureau published no index for October 2025, so the twelve-month figures stand on a bridged base\./);
  assert.doesNotMatch(s, /Stale|At the last run/);
  const old = copy();
  old.stale = true;
  old.months_behind = 6;
  old.problems = ['CUSR0000SEHC: not read from the store (HTTPError)'];
  old.rents.price_index.rent.bridged = false;
  const t = F.statusHtml(old);
  assert.match(t, /<b class="rh-warn">Stale: the newest month is 6 months old\.<\/b>/);
  assert.match(t, /At the last run: CUSR0000SEHC: not read from the store \(HTTPError\)/);
  assert.doesNotMatch(t, /published no index/);
  assert.match(F.statusHtml({ ok: false, why: 'the price index\'s rent series could not be read: rent' }), /^<b>No reading yet\.<\/b> the price index&#39;s rent series could not be read: rent$/);
  assert.match(F.statusHtml(null), /has not written its first document/);
});

test('each chart draws its own rows from the first figure any of its series has to the last', () => {
  const rent = F.chartData(DOC, 'rent');
  assert.deepEqual([rent.keys[0], rent.keys[rent.keys.length - 1], rent.keys.length, rent.quarterly], ['2000-01', '2026-10', 322, false], 'the rent chart stops at the index\'s month, not at the mortgage rate\'s');
  assert.deepEqual(rent.series.map((s) => [s.field, s.ink]), [['rent', '#c98500'], ['oer', '#3987e5']]);
  const listings = F.chartData(DOC, 'listings');
  assert.deepEqual([listings.keys[0], listings.keys.length, listings.series.length], ['2017-07', 112, 3], 'listings begin a year after Realtor.com\'s first month: no growth is made up before');
  const cuts = F.chartData(DOC, 'cuts');
  assert.deepEqual([cuts.keys[0], cuts.keys.length], ['2016-07', 124]);
  const mortgage = F.chartData(DOC, 'mortgage');
  assert.deepEqual([mortgage.keys[mortgage.keys.length - 1], mortgage.series[0].values[mortgage.keys.length - 1]], ['2026-12', 7.21], 'the weekly rate runs on to the current month');
  const leases = F.chartData(DOC, 'leases');
  assert.deepEqual([leases.quarterly, leases.keys[0], leases.keys[leases.keys.length - 1]], [true, '2000Q1', '2026Q3']);
  const ntr = leases.series[1].values;
  assert.equal(ntr[leases.keys.indexOf('2025Q3')], 1.26);
  assert.equal(ntr[leases.keys.indexOf('2025Q4')], null, 'the paused index is a hole after its last quarter, not a flat line');
  assert.equal(ntr[leases.keys.indexOf('2005Q4')], null, 'no change on the year in the index\'s own first year');
  assert.equal(F.chartData(DOC, 'nothing'), null);
  assert.equal(F.chartData({ history: [{ m: '2026-10', rent: 2.9 }] }, 'rent'), null, 'one month is not a line');
});

test('a chart is drawn as wide as its box, with thin lines, a legend for several series and every end figure in the margin', () => {
  const svg = F.lineSvg(DOC, 'values', 640);
  assert.match(svg, /^<div class="rh-legend"><span><i style="background:#c98500"><\/i>Zillow Home Value Index<\/span><span><i style="background:#3987e5"><\/i>Housing agency index \(purchase only\)<\/span><span><i style="background:#d95926"><\/i>Case-Shiller national<\/span><\/div><svg class="rh-chart" viewBox="0 0 640 250"/);
  assert.equal((svg.match(/<polyline /g) || []).length, 3);
  assert.equal((svg.match(/stroke-width="2" stroke-linejoin="round"/g) || []).length, 3);
  const ends = [...svg.matchAll(/<text class="rh-val" x="(\d+)" y="([\d.]+)">([^<]+)<\/text>/g)].map((m) => [Number(m[1]), Number(m[2]), m[3]]);
  assert.deepEqual(ends.map((e) => e[2]).sort(), ['+2.1% Sep 26', '+2.3% Sep 26', '−1.5% Oct 26']);
  assert.ok(ends.every((e) => e[0] === 640 - 116 + 20), 'every end figure starts in the same margin column');
  const ys = ends.map((e) => e[1]).sort((a, b) => a - b);
  assert.ok(ys[1] - ys[0] >= 14 && ys[2] - ys[1] >= 14, 'end figures never sit on one another');
  assert.equal((svg.match(/class="rh-key"/g) || []).length, 3, 'with several series each end figure carries its series\' dot');
  const one = F.lineSvg(DOC, 'cuts', 640);
  assert.doesNotMatch(one, /rh-legend|rh-key/, 'one series needs neither a legend nor a dot');
  assert.match(one, />33\.3% Oct 26<\/text>/);
  const phone = F.lineSvg(DOC, 'leases', 336);
  assert.match(phone, /viewBox="0 0 336 230"/);
  assert.match(phone, />\+1\.3% Q3 25<\/text>/);
  assert.match(phone, />\+2\.8% Q3 26<\/text>/);
  assert.match(phone, /for one quarter's figures\./);
  assert.match(F.lineSvg(DOC, 'rent', 5000), /viewBox="0 0 1000 250"/, 'never wider than a thousand units');
  assert.equal(F.lineSvg({}, 'rent', 640), '');
  // a hole in a series breaks its line: the paused research index is not joined across
  assert.equal((F.lineSvg(DOC, 'leases', 640).match(/<polyline /g) || []).length, 3);
  const holed = copy();
  holed.history.forEach((row) => { if (row.m >= '2020-03' && row.m <= '2020-06') delete row.cuts; });
  assert.equal((F.lineSvg(holed, 'cuts', 640).match(/<polyline /g) || []).length, 2);
});

test('the hover line reads one month or quarter and says when a figure is not published', () => {
  const values = F.chartData(DOC, 'values'), last = values.keys.length - 1;
  assert.equal(values.keys[last], '2026-10');
  const tip = F.tipText(values, last);
  assert.match(tip, /^<b>October 2026<\/b> /);
  assert.match(tip, /Zillow Home Value Index −1\.52%/);
  assert.match(tip, /Housing agency index \(purchase only\) not published/);
  const leases = F.chartData(DOC, 'leases');
  assert.match(F.tipText(leases, leases.keys.indexOf('2022Q2')), /^<b>2022 Q2<\/b> .*New-tenant rent \(research index\) \+13\.18%/);
  const mortgage = F.chartData(DOC, 'mortgage');
  assert.match(F.tipText(mortgage, mortgage.keys.length - 1), /^<b>December 2026<\/b> .*30-year fixed rate, monthly average 7\.21%/);
  assert.equal(F.tipText(values, -1), '');
  assert.equal(F.tipText(null, 0), '');
});

test('the figures table shows the newest months first, marks the bridged rows and opens whole', () => {
  const html = F.figuresHtml(DOC, 24);
  assert.equal((html.match(/<tr><td class="l">/g) || []).length, 24);
  assert.match(html, /<thead><tr><th class="l">Month<\/th><th>Rent<\/th><th>Owners&#39; equiv\.<\/th><th>Shelter<\/th><th>Rent, 3-mo pace<\/th><th>For sale<\/th><th>New listings<\/th><th>Price cuts<\/th><th>Days<\/th><th>Zillow<\/th><th>Agency<\/th><th>Case-Shiller<\/th><th>Mortgage<\/th><\/tr><\/thead>/);
  assert.match(html, /<tbody><tr><td class="l">Dec 2026<\/td><td>–<\/td>/, 'the current month holds the mortgage rate and nothing else yet');
  assert.match(html, /<tr><td class="l">Oct 2026 \*<\/td><td>\+2\.90%<\/td><td>\+3\.44%<\/td><td>\+3\.41%<\/td><td>\+2\.52%<\/td><td>\+7\.6%<\/td><td>−7\.5%<\/td><td>33\.3%<\/td><td>63<\/td><td>−1\.52%<\/td><td>–<\/td><td>–<\/td><td>7\.33%<\/td><\/tr>/);
  assert.match(html, /<p class="rh-fine">\* a rent figure in this row is measured from, or is, a month the bureau did not publish/);
  assert.equal((F.figuresHtml(DOC).match(/<tr><td class="l">/g) || []).length, DOC.history.length);
  assert.equal(DOC.history.length, 324);
  assert.doesNotMatch(F.figuresHtml({ history: DOC.history.slice(0, 12) }), /rh-fine/, 'no footnote where nothing is marked');
});

test('every publisher is credited under the figures, Realtor.com with a link to its data library', () => {
  const html = F.sourcesHtml(DOC);
  assert.equal((html.match(/<li><b>/g) || []).length, 8);
  assert.match(html, /<li><b>Realtor\.com® Economic Research<\/b> - homes for sale, new listings, pending listings, price cuts, days on the market, asking price\. <a href="https:\/\/www\.realtor\.com\/research\/data\/" target="_blank" rel="noopener">its data library<\/a> <span class="rh-ids">ACTLISCOUUS, NEWLISCOUUS, PENLISCOUUS, PRIREDCOUUS, MEDDAYONMARUS, MEDLISPRIUS<\/span><\/li>/);
  assert.match(html, /<li><b>Zillow<\/b> - Zillow Home Value Index, all homes, United States\. <a href="https:\/\/www\.zillow\.com\/research\/data\/"/);
  assert.match(html, /<li><b>U\.S\. Bureau of Labor Statistics<\/b> - new-tenant rent \(R-CPI-NTR\) and all-tenant regressed rent \(R-CPI-ATR\), quarterly\./);
  const links = [...html.matchAll(/href="([^"]+)"/g)].map((m) => m[1]);
  assert.equal(links.length, 8);
  assert.ok(links.every((u) => /^https:\/\/www\.(bls\.gov|census\.gov|realtor\.com|zillow\.com|fhfa\.gov|spglobal\.com|freddiemac\.com)\//.test(u)));
  assert.match(html, /The bureau published no price index for 2025-10\./);
  assert.match(html, /it paused them in April 2026/);
  assert.match(html, /They are not advice\.<\/li><\/ul>$/);
  // an address that is not one of the publishers' own is never made a link
  const odd = copy();
  odd.sources[0].link = 'https://example.org/x';
  odd.sources[1].link = 'javascript:alert(1)';
  odd.sources[2].name = '<b>x</b>';
  odd.sources[2].credit = '<script>';
  const out = F.sourcesHtml(odd);
  assert.equal((out.match(/href=/g) || []).length, 6);
  assert.doesNotMatch(out, /example\.org|javascript:|<script>/);
});

test('the page has its sections, its hosts and the script, and the script keeps the data colours to itself', () => {
  for (const id of ['rh-status', 'rh-tiles', 'rh-rent', 'rh-pace', 'rh-leases', 'rh-vacancy', 'rh-listings', 'rh-cuts', 'rh-values', 'rh-mortgage', 'rh-figures', 'rh-figures-count', 'rh-figures-open', 'rh-sources']) {
    assert.equal((PAGE.match(new RegExp('id="' + id + '"', 'g')) || []).length, 1, id);
  }
  assert.deepEqual(Object.keys(F.CHARTS), ['rent', 'pace', 'leases', 'vacancy', 'listings', 'cuts', 'values', 'mortgage']);
  for (const id of Object.keys(F.CHARTS)) assert.ok(PAGE.includes('id="rh-' + id + '"'), id);
  assert.deepEqual([...PAGE.matchAll(/data-jh-sec="(\d)"/g)].map((m) => m[1]), ['1', '2', '3', '4', '5', '6', '7']);
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-rents-housing">/);
  assert.match(PAGE, /<script src="\/jh-rents-housing\.js\?v=\d{8}[a-z]"><\/script>/);
  assert.match(PAGE, /window\.JHRentsHousing\.mount\(window\)/);
  assert.match(PAGE, /\.rh-chart\{display:block;width:100%;height:auto/);
  assert.match(SRC, /jh-reskin-skip/);
  assert.deepEqual(F.INK, ['#c98500', '#3987e5', '#d95926']);
  assert.equal(F.KEY, 'data/rents-housing.json');
  assert.doesNotMatch(SRC, /innerHTML\s*=\s*[^;]*\bdoc\.(headline|notes)\b(?![^;]*esc\()/, 'the document\'s words reach the page escaped');
  for (const word of ['zillowstatic', 'redfin', 'apartmentlist']) assert.doesNotMatch(SRC + PAGE, new RegExp(word, 'i'), word);
  assert.doesNotMatch(PAGE, /<script[^>]*>[^<]*(fetch|XMLHttpRequest)/, 'the page asks for its document through the script only');
});
