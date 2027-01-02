'use strict';
// The Taiwan monthly sales page (taiwan-revenue.html + jh-taiwan-revenue.js) against a document made by the engine's
// own code: tests/fixtures/taiwan-revenue.json.gz is justhodl-taiwan-revenue's first run on its tests' publisher
// (66 companies, 35 months, five of the hardware chain, November 2026 being filed).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-taiwan-revenue.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'taiwan-revenue.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'taiwan-revenue.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-taiwan-revenue.js'), 'utf8');

test('figures read as figures: billions of New Taiwan dollars, signed changes, months by name', () => {
  assert.deepEqual([F.bn(586890319), F.bn(47300000), F.bn(2029553), F.bn(null)], ['587', '47.3', '2.03', '–']);
  assert.deepEqual([F.pct(59.71), F.pct(-5.64), F.pct(0), F.pct(36299.42), F.pct(undefined)], ['+59.7%', '−5.6%', '0.0%', '+36,299%', '–']);
  assert.deepEqual([F.pts(9.41), F.pts(-18.81), F.pts(null)], ['+9.4', '−18.8', '–']);
  assert.deepEqual([F.monthName('2026-10'), F.monthShort('2013-01'), F.day('2026-12-07'), F.monthName('x')], ['October 2026', 'Jan 2013', '7 Dec', '–']);
});

test('the glance tiles are the engine\'s own figures', () => {
  const t = F.tiles(DOC);
  assert.deepEqual(t.map((x) => x[0]), ['Hardware chain, on the year', 'Chain companies growing', 'Median chain company', 'Whole market, on the year', 'Month being filed', 'History held']);
  assert.equal(t[0][1], F.pct(DOC.chain.all.yoy));
  assert.equal(t[1][1], DOC.chain.pulse.growing + ' of ' + DOC.chain.pulse.companies);
  assert.equal(t[3][1], F.pct(DOC.market.now.yoy));
  assert.deepEqual([t[4][1], t[4][2]], ['Nov 2026', '10 of about 66 filed, 2 of the chain']);
  assert.deepEqual([t[5][1], t[5][2]], ['Jan 2024 on', '66 companies']);
  assert.deepEqual(F.tiles(Object.assign({}, DOC, { in_progress: null }))[4].slice(1), ['none', 'the last month is whole']);
  assert.equal((F.tilesHtml(DOC).match(/class="tw-tile"/g) || []).length, 6);
});

test('one bar for each part of the chain, to the right for growth and to the left in red for a fall, its figure beside it', () => {
  const groups = DOC.chain.groups;
  const svg = F.groupsSvg(groups);
  const bars = [...svg.matchAll(/<rect x="[\d.]+" y="\d+" width="([\d.]+)" height="20" rx="4" fill="(#[0-9a-f]{6})"><title>([^<]+)<\/title>/g)];
  assert.equal(bars.length, groups.length);
  assert.deepEqual(groups.map((g) => g.role), DOC.chain.roles, 'in the engine\'s order');
  assert.ok(bars.every((m) => m[2] === '#f0b429'), 'every group grew in this document');
  bars.forEach((m, i) => assert.ok(m[3].startsWith(groups[i].role + ': ' + F.pct(groups[i].yoy) + ' on the year'), groups[i].role));
  const mixed = F.groupsSvg([{ role: 'A', yoy: 50, yoy_3m: 40, quickening: 1, companies: 2, revenue: 5e6 }, { role: 'B', yoy: -25, yoy_3m: -20, quickening: -3, companies: 1, revenue: 1e6 }, { role: 'C', yoy: null }]);
  const two = [...mixed.matchAll(/<rect x="([\d.]+)" y="\d+" width="([\d.]+)"[^>]*fill="(#[0-9a-f]{6})"/g)];
  assert.deepEqual(two.map((m) => m[3]), ['#f0b429', '#e07a6a']);
  assert.ok(Math.abs(+two[0][2] / +two[1][2] - 2) < 0.02, 'lengths are in proportion');
  assert.ok(Math.abs(+two[1][1] + +two[1][2] - +two[0][1]) < 0.2, 'both start at the same zero line');
  assert.match(mixed, />−25\.0% · 1 company · NT\$1\.00bn</);
  assert.equal(F.groupsSvg([]), '');
});

test('every company of the chain is a row, with its own line, and the table sorts and filters by what it makes', () => {
  const all = F.companyRows(DOC, 'All');
  assert.equal(all.length, DOC.chain.companies.length);
  const html = F.companiesHtml(all, {});
  assert.equal((html.match(/<tr><td class="l">\d{4}<\/td>/g) || []).length, all.length);
  assert.match(html, /<b>TSMC<\/b><span class="tw-zh">台積電<\/span>/);
  assert.match(html, /<a class="tw-link" href="\/chart\.html\?s=TSM" data-chart="TSM">TSM<\/a>/);
  assert.equal((html.match(/class="tw-spark"/g) || []).length, all.length);
  assert.equal((html.match(/class="tw-flag">record</g) || []).length, all.filter((c) => c.record).length);
  assert.deepEqual(F.companyRows(DOC, 'Server makers').map((c) => c.code), ['2317', '2382']);
  assert.deepEqual(F.sortRows(all, 'yoy', 'desc').map((c) => c.code).slice(0, 2), ['2382', '5274']);
  assert.deepEqual(F.sortRows(all, 'name', 'asc').map((c) => c.name)[0], 'Aspeed');
  assert.deepEqual(F.sortRows([{ a: null, k: 1 }, { a: 2, k: 2 }, { a: -1, k: 3 }, { k: 4 }], 'a', 'asc').map((r) => r.k), [3, 2, 1, 4]);
  assert.deepEqual(F.sortRows([{ a: true, k: 1 }, { a: false, k: 2 }, { a: true, k: 3 }], 'a', 'desc').map((r) => r.k), [1, 3, 2]);
  for (const h of F.COMPANY) assert.ok(h[0] in all[0], h[0] + ' is a field the engine publishes for a company');
  const c = all[0];
  assert.match(F.spark(c), new RegExp('<title>' + c.series.length + ' months from '));
  assert.equal(F.spark({ series: [5], name: 'x' }), '');
  assert.match(F.companiesHtml([], {}), /No company to show/);
});

test('the month being filed says how far it is, who of the chain has filed, and when the bank first saw them', () => {
  const html = F.filingHtml(DOC);
  assert.match(html, /<b>10<\/b> of about 66 companies have filed <b>November 2026<\/b>/);
  assert.match(html, /<rect x="0" y="0" width="151\.5" height="14"/);
  assert.equal((html.match(/<tr><td class="l">\d{4}<\/td>/g) || []).length, 2);
  assert.match(html, /<b>TSMC<\/b><\/td><td class="l">Foundry<\/td><td>631<\/td><td>\+50\.0%<\/td><td class="l">on or before 7 Dec<\/td>/);
  const later = JSON.parse(JSON.stringify(DOC));
  later.in_progress.chain[0].seen_on_or_before = false;
  later.in_progress.chain[0].first_seen = '2026-12-10';
  assert.match(F.filingHtml(later), /<td class="l">10 Dec<\/td>/);
  assert.match(F.filingHtml(Object.assign({}, DOC, { in_progress: null })), /No month is being filed: October 2026 is whole/);
});

test('the month-by-month charts are the engine\'s history, drawn like the world chip sales page; industries and movers are the engine\'s lists', () => {
  const rows = F.historyRows(DOC), h = DOC.history;
  assert.equal(rows.length, h.months.length);
  assert.deepEqual([rows[0].m, rows[rows.length - 1].m], [h.from, DOC.month]);
  const last = rows[rows.length - 1];
  assert.equal(last.market, h.groups.market.revenue[h.months.length - 1] / 1e6);
  assert.equal(last.market_yoy, DOC.market.yoy[DOC.market.yoy.length - 1]);
  assert.equal(last.chain_yoy_3m, DOC.chain.all.yoy_3m);
  assert.ok(Math.abs(last.market_3mma - (h.groups.market.revenue.slice(-3).reduce((a, b) => a + b, 0) / 3e6)) < 1e-9);
  assert.equal(rows[0].market_3mma, null, 'no three-month average before three months');
  for (const id of ['sales', 'cycle', 'mix', 'breadth']) {
    const html = F.chartHtml(DOC, id, 'all', 900);
    assert.match(html, new RegExp('<svg class="mc-chart"[^>]*data-mc-chart="' + id + '"'), id);
    assert.equal((html.match(/<polyline /g) || []).length, F.CHARTS[id].series.length, id + ': a line for each series');
    assert.match(html, /<p class="mc-credit">Source: Taiwan Stock Exchange and Taipei Exchange[^<]*\(Open Government Data License, version 1\.0 \(Taiwan\)\)<\/p>/, id + ': the source under the chart');
    assert.match(html, /data-mc-tip="/);
  }
  assert.match(F.chartHtml(DOC, 'breadth', 'all', 900), /class="mc-ref"/, 'the half-way line');
  const fake = rows.map((r, i) => Object.assign({}, r, { market_yoy_3m: i < 3 ? -2 : 4 }));
  assert.deepEqual(F.downturns(fake), [{ start: rows[0].m, end: rows[2].m }]);
  assert.deepEqual(F.spanList(DOC).map((s) => s[0]), ['5', '10', 'all']);
  assert.equal(F.spanList(DOC)[2][1], 'Since ' + h.from.slice(0, 4));
  const table = F.figuresHtml(DOC, 3);
  assert.equal((table.match(/<tr><td class="l">/g) || []).length, 3);
  assert.match(table, new RegExp('<td class="l">' + F.monthName(DOC.month) + '</td><td>' + F.nt(last.market).replace('$', '\\$') + '</td>'));
  const older = Object.assign({}, DOC); delete older.history;
  assert.equal(F.historyRows(older).length, DOC.market.months.length, 'an older document still draws its five years of the market');
  assert.match(F.chartHtml(older, 'sales', 'all', 900), /data-mc-chart="sales"/);
  assert.deepEqual([F.nt(6794.8), F.nt(587.4), F.nt(null)], ['NT$6.79tn', 'NT$587bn', '–']);
  const ind = F.industriesHtml(DOC.industries, {});
  assert.equal((ind.match(/<tr><td class="l"><b title="/g) || []).length, DOC.industries.length);
  assert.match(ind, /<b title="水泥工業">Cement<\/b><\/td><td>40<\/td>/);
  for (const h of F.INDUSTRY) assert.ok(h[0] in DOC.industries[0], h[0]);
  assert.equal(F.sortRows(DOC.industries, 'yoy', 'desc')[0].industry, 'Computers and peripherals');
  const mv = F.moversHtml(DOC.movers);
  assert.match(mv, /Largest rises · \d+/);
  assert.equal((mv.match(/<tr><td class="l">\d{4}<\/td>/g) || []).length, DOC.movers.up.length + DOC.movers.down.length);
});

test('the words name the source, its licence and the limits; a chain code filed under another name is said', () => {
  const status = F.statusHtml(DOC);
  assert.match(status, /<b>October 2026<\/b> is the last whole month: <b>66 companies<\/b>, history from January 2024/);
  assert.match(status, /Open Government Data License, version 1\.0 \(Taiwan\)/);
  assert.match(status, /<b>1 chain code is filed under another name and left out\.<\/b>/);
  assert.doesNotMatch(F.statusHtml(Object.assign({}, DOC, { checks: { name_differs: [] } })), /left out/);
  const notes = F.notesHtml(DOC);
  assert.match(notes, /Revenue only - no profit, no orders, no guidance/);
  assert.match(notes, /No score and no advice/);
});

test('the page has a place for everything the script draws, numbered, and reads the engine\'s document', () => {
  const ids = [...SRC.matchAll(/\$\("(tw-[a-z-]+)"\)/g)].map((m) => m[1]);
  assert.ok(ids.length >= 10);
  for (const id of new Set(ids)) assert.ok(PAGE.includes('id="' + id + '"'), id + ' is on the page');
  assert.deepEqual([...PAGE.matchAll(/<section id="(s-[a-z]+)" data-jh-sec="(\d)"/g)].map((m) => m[2]), ['1', '2', '3', '4', '5', '6', '7', '8', '9']);
  assert.ok(PAGE.indexOf('/jh-month-charts.js?v=') > 0 && PAGE.indexOf('/jh-month-charts.js?v=') < PAGE.indexOf('/jh-taiwan-revenue.js?v='), 'the chart kit loads first');
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-taiwan-revenue">/);
  assert.match(PAGE, /<script src="\/jh-taiwan-revenue\.js\?v=\d{8}[a-z]"><\/script>/);
  assert.equal(F.KEY, 'data/taiwan-revenue.json');
  assert.ok(!/[\w.+-]+\x40[\w-]+\.[\w.-]+/.test(PAGE + SRC), 'no address on the page or in the script');
  for (const href of [...PAGE.matchAll(/<a href="\/([a-z-]+\.html)"/g)].map((m) => m[1])) assert.ok(fs.existsSync(path.join(R, href)), href + ' exists');
});
