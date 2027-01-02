'use strict';
// The fundamentals history page (fundamentals-history.html + jh-fundamentals-history.js) against the bank's own
// documents: tests/fixtures/fundamentals-history-aapl.json.gz and -jpm.json.gz are justhodl-fundamentals-history's
// histories of two real companies, and -index.json.gz its index, all built by the engine's own code from the SEC
// company-facts documents ops 7331 cut down on 2026-12-07 (no registration number, no filing number). Apple: twenty
// fiscal years, two share splits, the January 2010 restatement of fiscal 2009. JPMorgan: a bank, no cost of revenue.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-fundamentals-history.js'));
const unpack = (name) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', name))).toString('utf8'));
const AAPL = unpack('fundamentals-history-aapl.json.gz');
const JPM = unpack('fundamentals-history-jpm.json.gz');
const INDEX = unpack('fundamentals-history-index.json.gz');
const PAGE = fs.readFileSync(path.join(R, 'fundamentals-history.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-fundamentals-history.js'), 'utf8');
const year = (doc, fy) => doc.years.findIndex((y) => y.fy === fy);
const quarter = (doc, fy, q) => doc.quarters.findIndex((x) => x.fy === fy && x.q === q);

test('figures read as figures: dollars by size, per-share, share counts, signed growth and plain shares', () => {
  assert.deepEqual([F.money(478834000000), F.money(57048000000), F.money(812300000), F.money(45200000), F.money(9500), F.money(-2500000000), F.money(null)],
    ['$478.8bn', '$57.05bn', '$812m', '$45.2m', '$9,500', '−$2.50bn', '–']);
  assert.deepEqual([F.per(8.98), F.per(-2.63), F.per(0.0325), F.per(undefined)], ['$8.98', '−$2.63', '$0.0325', '–']);
  assert.deepEqual([F.count(14720000000), F.count(945355000), F.count(NaN)], ['14.72bn', '945.4m', '–']);
  assert.deepEqual([F.pct(15.06), F.pct(-3.4), F.pct(0), F.share(48.79), F.times(503.4), F.times(2.88)], ['+15.1%', '−3.4%', '0.0%', '48.8%', '503×', '2.88×']);
  assert.deepEqual([F.millions(394328000000), F.millions(12300000), F.millions(-450000), F.millions(null)], ['394,328', '12.3', '−0.45', '']);
  assert.deepEqual([F.day('2026-11-03'), F.day('x')], ['3 Nov 2026', null]);
  assert.deepEqual([F.spell(' brk.b '), F.spell('aapl<script>'), F.spell('')], ['BRK-B', 'AAPLSCRIPT', '']);
});

test('the address names the company the way the research desk does, and a cache-buster is not taken for one', () => {
  assert.deepEqual([F.wanted('?ticker=msft'), F.wanted('?t=brk.b'), F.wanted('?s=NVDA&x=1'), F.wanted('?x=1&ticker=JPM#top')], ['MSFT', 'BRK-B', 'NVDA', 'JPM']);
  assert.deepEqual([F.wanted('?t=1796667506379'), F.wanted('?v=20261207'), F.wanted(''), F.wanted(undefined)], ['', '', '', ''], 'ops 7334, first run: ?t=<milliseconds> opened a company called 1796667506379');
  assert.equal(F.wanted('?t=1796667506379&ticker=COST'), 'COST');
  assert.equal(F.wanted('?ticker=%3Cscript%3E'), 'SCRIPT');
});

test('a line reads as it stands now, on today\'s shares, or as it was first filed', () => {
  const i = year(AAPL, 2012);
  assert.equal(F.column(AAPL, 'eps_diluted', 'y', 'first')[i], 44.15, 'what the market was told in October 2012');
  assert.equal(F.column(AAPL, 'eps_diluted', 'y', 'now')[i], 1.5775, 'after seven for one and four for one');
  assert.equal(F.column(AAPL, 'revenue', 'y', 'now')[year(AAPL, 2022)], 394328000000);
  const j = year(AAPL, 2009);
  assert.deepEqual([F.column(AAPL, 'revenue', 'y', 'first')[j], F.column(AAPL, 'revenue', 'y', 'now')[j]], [36537000000, 42905000000], 'fiscal 2009 was restated in January 2010');
  assert.deepEqual(F.column(AAPL, 'no_such_line', 'y', 'now'), AAPL.years.map(() => null));
  assert.equal(F.column(AAPL, 'revenue', 'q', 'now').length, AAPL.quarters.length);
  assert.deepEqual([F.label(AAPL, 'y', i), F.label(AAPL, 'y', i, true), F.label(AAPL, 'q', quarter(AAPL, 2025, 4)), F.label(AAPL, 'q', quarter(AAPL, 2025, 4), true)],
    ['2012', 'Fiscal 2012', 'Q4 25', 'Fiscal 2025, quarter 4']);
  assert.equal(F.when(AAPL, 'y', i), 'year ended 29 Sep 2012, filed 31 Oct 2012');
  assert.equal(F.when(AAPL, 'y', 0), 'year ended 29 Sep 2007, known from a filing of 27 Oct 2009', 'a year from before the company filed with tags');
});

test('the glance tiles are the company\'s newest fiscal year and what the bank counted', () => {
  const t = F.tiles(AAPL);
  assert.deepEqual(t.map((x) => x.id), ['depth', 'newest', 'revenue', 'profit', 'eps', 'fcf', 'restated', 'splits']);
  assert.deepEqual(t.map((x) => x.value), ['20', 'Fiscal 2026', '$478.8bn', '$132.2bn', '$8.98', '$136.1bn', '4.3%', '2']);
  assert.equal(t[0].sub, 'fiscal 2007 to fiscal 2026 · 74 quarters');
  assert.equal(t[1].sub, 'ended 26 Sep 2026 · filed 3 Nov 2026');
  assert.equal(t[2].sub, '+15.1% on the year before');
  assert.equal(t[3].sub, '27.6% of revenue');
  assert.equal(t[6].sub, '265 of 6,141 figures were stated differently by a later filing');
  assert.equal(t[7].sub, '7 for 1 (2014) · 4 for 1 (2020)');
  const bank = F.tiles(JPM);
  assert.deepEqual(bank.map((x) => x.id), ['depth', 'newest', 'revenue', 'profit', 'eps', 'restated', 'splits'], 'a bank files no capital spending: no free cash flow tile');
  assert.match(bank[1].sub, /newest quarter ended 30 Sep 2026$/);
  assert.equal(bank[6].sub, 'none seen in its filings');
  assert.equal((F.tilesHtml(AAPL).match(/class="fh-tile"/g) || []).length, 8);
  assert.match(F.statusHtml(AAPL), /^<b>AAPL<\/b> · Apple Inc\. · fiscal years end around 26 September · newest filing read 3 Nov 2026/);
});

test('each chart draws the company\'s own years; a chart with nothing to draw is left out', () => {
  const rev = F.chartModel(AAPL, 'revenue', 'y', 'now');
  assert.equal(rev.labels.length, 20);
  assert.deepEqual([rev.labels[0], rev.labels[19], rev.series[0].values[19]], ['2007', '2026', 478834000000]);
  const svg = F.chartSvg(rev, 640);
  assert.equal((svg.match(/class="fh-bar"/g) || []).length, 20);
  assert.match(svg, /data-fh-chart="revenue"[^>]*data-mode="band"/);
  assert.match(svg, /aria-label="Revenue, fiscal year by fiscal year"/);
  assert.match(svg, /data-fh-tip="revenue">.*Fiscal 2026.*\$478\.8bn/);
  const margins = F.chartModel(AAPL, 'margins', 'y', 'now');
  assert.deepEqual(margins.series.map((s) => s.name), ['Gross margin', 'Operating margin', 'Net margin']);
  assert.deepEqual(margins.series.map((s) => s.values[19]), AAPL.metrics.y.gross_margin_pct.slice(-1).concat(AAPL.metrics.y.operating_margin_pct.slice(-1), AAPL.metrics.y.net_margin_pct.slice(-1)),
    'the page works the margins out the way the bank does');
  const msvg = F.chartSvg(margins, 640);
  assert.equal((msvg.match(/<polyline/g) || []).length, 3);
  assert.equal((msvg.match(/class="fh-legend"/g) || []).length, 1);
  assert.deepEqual(F.chartModel(AAPL, 'fcf', 'y', 'now').series[0].values.slice(-1), AAPL.metrics.y.free_cash_flow.slice(-1));
  assert.equal(F.chartModel(JPM, 'fcf', 'y', 'now'), null, 'no capital spending filed: no free cash flow chart');
  assert.equal(F.chartModel(JPM, 'margins', 'y', 'now').series.length, 1, 'a bank has a net margin and no gross or operating one');
  assert.equal(F.chartSvg(null, 640), '');
  assert.equal(F.chartModel(AAPL, 'no_such_chart', 'y', 'now'), null);
  [320, 640, 1400].forEach((w) => assert.match(F.chartSvg(rev, w), new RegExp('viewBox="0 0 ' + Math.max(300, Math.min(1000, w)) + ' ')));
});

test('quarters: a quarter worked out from the year so far is drawn lighter and said so', () => {
  const rev = F.chartModel(AAPL, 'revenue', 'q', 'now');
  assert.equal(rev.labels.length, 74);
  const svg = F.chartSvg(rev, 640);
  assert.equal((svg.match(/class="fh-bar fh-worked"/g) || []).length, rev.series[0].worked.filter(Boolean).length);
  assert.equal(rev.series[0].worked.filter(Boolean).length, 7, 'the fourth quarters Apple did not file on their own: the year less nine months');
  const at = rev.at.indexOf(quarter(AAPL, 2025, 4));
  assert.equal(rev.series[0].values[at], 102466000000);
  assert.match(F.tipText(rev, at), /<b>Fiscal 2025, quarter 4<\/b>.*quarter ended 27 Sep 2025, filed 31 Oct 2025.*\$102\.5bn.*worked out from other filed figures, not filed on its own/);
  assert.doesNotMatch(F.tipText(rev, rev.at.indexOf(quarter(AAPL, 2025, 1))), /worked out/);
  const fcf = F.chartModel(AAPL, 'fcf', 'q', 'now'), q2 = fcf.at.indexOf(quarter(AAPL, 2025, 2)), q1 = fcf.at.indexOf(quarter(AAPL, 2025, 1));
  assert.deepEqual([fcf.series[0].worked[q1], fcf.series[0].worked[q2]], [false, true], 'cash flow is filed for the year so far: free cash flow of a later quarter is worked out too');
  assert.equal(fcf.series[0].values[q2], 23952000000 - 3071000000);
  assert.ok((F.chartSvg(fcf, 640).match(/class="fh-bar fh-worked"/g) || []).length >= 40);
  assert.equal(F.chartModel(AAPL, 'fcf', 'y', 'now').series[0].worked.filter(Boolean).length, 0);
  assert.equal(F.tipText(rev, -1), '');
  assert.equal(F.tipText(rev, 999), '');
});

test('the hover line says what was first filed, what it was changed to, and what it is on today\'s shares', () => {
  const eps = F.chartModel(AAPL, 'eps', 'y', 'now'), i = eps.at.indexOf(year(AAPL, 2012));
  const tip = F.tipText(eps, i);
  assert.match(tip, /<b>Fiscal 2012<\/b>/);
  assert.match(tip, /<b>\$1\.58<\/b>/);
  assert.match(tip, /first filed \$44\.15 on 31 Oct 2012, changed to \$6\.31 by a filing of 27 Oct 2014/);
  assert.match(tip, /\$1\.58 on today&#39;s shares/);
  const first = F.chartModel(AAPL, 'eps', 'y', 'first');
  assert.equal(first.series[0].values[i], 44.15);
  assert.doesNotMatch(F.tipText(first, i), /on today/);
  const plain = F.tipText(F.chartModel(AAPL, 'revenue', 'y', 'now'), 15);
  assert.doesNotMatch(plain, /first filed|today/);
});

test('the statements list every line read, mark what was changed and what was worked out, and open whole', () => {
  const income = F.statementRows(AAPL, 'income', 'y', 'now');
  assert.deepEqual(income.map((r) => r.key).slice(0, 4), ['revenue', 'cost_of_revenue', 'gross_profit', 'research']);
  assert.deepEqual(F.statementRows(AAPL, 'balance', 'y', 'now').map((r) => r.key).includes('total_debt'), true);
  assert.deepEqual(F.statementRows(JPM, 'income', 'y', 'now').map((r) => r.key).includes('gross_profit'), false);
  const html = F.statementHtml(AAPL, 'income', 'y', 'now', 0);
  assert.equal((html.match(/<th title=/g) || []).length, 20);
  assert.match(html, /<tr data-fh-line="revenue"><td class="l fh-stick">Revenue<\/td>/);
  assert.match(html, /title="first filed \$36\.54bn on 27 Oct 2009, changed to \$42\.91bn by a filing of 25 Jan 2010">42,905<\/td>/);
  assert.match(html, />478,834<\/td><\/tr>/);
  assert.match(html, /title="year ended 26 Sep 2026, filed 3 Nov 2026">2026<\/th>/);
  const quarters = F.statementHtml(AAPL, 'cash_flow', 'q', 'now', 12);
  assert.equal((quarters.match(/<th title=/g) || []).length, 12, 'the newest twelve quarters until the whole history is opened');
  assert.ok((quarters.match(/class="fh-wo"/g) || []).length >= 12, 'cash flow is filed for the year so far: its quarters are worked out');
  assert.equal((F.statementHtml(AAPL, 'cash_flow', 'q', 'now', 0).match(/<th title=/g) || []).length, 74);
  const ratios = F.statementRows(AAPL, 'ratios', 'y', 'now');
  assert.deepEqual(ratios.map((r) => r.key).slice(0, 3), ['revenue_growth_pct', 'gross_margin_pct', 'operating_margin_pct']);
  assert.deepEqual(F.statementRows(AAPL, 'ratios', 'y', 'first').map((r) => r.key), ['gross_margin_pct', 'operating_margin_pct', 'net_margin_pct', 'free_cash_flow'],
    'as first filed, only what the page works out itself');
  assert.match(F.statementHtml(JPM, 'ratios', 'y', 'now', 0), /Net margin/);
  assert.match(F.statementHtml({ years: [], quarters: [], items: {}, metrics: {} }, 'income', 'y', 'now', 0), /Nothing of this statement is filed/);
});

test('what was changed after filing is listed largest first; a change that is only a share split is counted apart', () => {
  const got = F.changes(AAPL, 'y');
  assert.equal(got.rows.length, 87);
  assert.equal(got.bySplit, 22);
  assert.deepEqual([got.rows[0].key, got.rows[0].period, got.rows[0].first, got.rows[0].now, got.rows[0].pct], ['deferred_tax', 'Fiscal 2009', -519000000, 1040000000, -300.4]);
  assert.ok(got.rows.every((r, i) => i === 0 || Math.abs(got.rows[i - 1].pct) >= Math.abs(r.pct)));
  assert.equal(got.rows.filter((r) => r.key === 'eps_diluted' && r.period === 'Fiscal 2012').length, 0, 'fiscal 2012 earnings per share changed only by the splits');
  const html = F.changesHtml(AAPL, 'y', 12);
  assert.equal((html.match(/<tr><td/g) || []).length, 12);
  assert.equal((F.changesHtml(AAPL, 'y', 0).match(/<tr><td/g) || []).length, 87);
  assert.match(html, /<td class="l">Income tax<\/td><td class="l">Fiscal 2009<\/td><td>\$2\.28bn<\/td><td class="l">27 Oct 2009<\/td><td>\$3\.83bn<\/td><td class="l">25 Jan 2010<\/td><td>\+68\.0%<\/td>/);
  assert.match(F.changesHtml({ years: [], quarters: [], items: {} }, 'y', 12), /No fiscal year figure was stated differently/);
});

test('splits are told with their evidence, and a line whose tag changed over the years says so', () => {
  const rows = F.tagRows(AAPL), rev = rows.find((r) => r.key === 'revenue');
  assert.equal(rev.text, '2007–2015 SalesRevenueNet · 2016 Revenues · 2017–2026 RevenueFromContractWithCustomerExcludingAssessedTax');
  assert.equal(rev.changes, 2);
  assert.equal(rows.find((r) => r.key === 'total_debt').text, 'worked out from other lines');
  const html = F.tagsHtml(AAPL, false);
  assert.match(html, /<b>7 for 1<\/b> between the filings of 24 Apr 2014 and 23 Jul 2014 · the share count was restated in 14 periods and earnings per share moved the other way in 20/);
  assert.match(html, /<b>4 for 1<\/b> between the filings of 31 Jul 2020 and 30 Oct 2020/);
  assert.equal((html.match(/<tr><td/g) || []).length, rows.filter((r) => r.changes > 0).length);
  assert.equal((F.tagsHtml(AAPL, true).match(/<tr><td/g) || []).length, rows.length);
  assert.match(F.tagsHtml(JPM, false), /No share split is seen in its filings/);
  assert.equal(F.splitText({ ratio: 0.05 }), '1 for 20');
  assert.equal(F.splitText({ ratio: 1.5 }), '1.5 for 1');
});

test('every company held is listed deepest first, filtered by ticker or name, and each one opens', () => {
  assert.deepEqual(INDEX.columns, ['ticker', 'name', 'first_fy', 'last_fy', 'years', 'quarters', 'last_end', 'last_filed', 'restated_cells', 'splits', 'lines']);
  const all = F.indexRows(INDEX, '');
  assert.equal(all.length, 7);
  assert.equal(all[0][0], 'AAPL', 'twenty fiscal years: the deepest');
  assert.ok(all.every((r, i) => i === 0 || all[i - 1][4] >= r[4]));
  assert.deepEqual(F.indexRows(INDEX, 'jp').map((r) => r[0]), ['JPM']);
  assert.deepEqual(F.indexRows(INDEX, 'costco').map((r) => r[0]), ['COST']);
  assert.deepEqual(F.indexRows(INDEX, 'zzz'), []);
  const html = F.indexHtml(INDEX, '', 3);
  assert.equal((html.match(/data-fh-open=/g) || []).length, 3);
  assert.match(html, /<a href="\?ticker=AAPL" data-fh-open="AAPL">AAPL<\/a><\/td><td class="l">Apple Inc\.<\/td><td>20<\/td><td>2007<\/td><td>2026<\/td><td>74<\/td>/);
  assert.match(F.indexHtml(INDEX, 'zzz', 0), /No company held matches that/);
  assert.deepEqual(F.indexTiles(INDEX).map((t) => t.value), ['7', '125', '6', '2,008']);
});

test('the SEC is credited, the two ways of reading are told, and the score beside the paid source is shown when the bank has one', () => {
  const html = F.sourcesHtml(INDEX);
  assert.deepEqual(Array.from(html.matchAll(/href="([^"]+)"/g)).map((m) => m[1]), ['https://www.sec.gov/edgar'], 'nothing but the SEC is linked');
  assert.match(html, /public domain/);
  assert.match(html, /A test of a rule on the past should use the first/);
  assert.match(html, /No score and no advice/);
  assert.doesNotMatch(html, /Held against the paid statements source/, 'this index has no score yet');
  const scored = JSON.parse(JSON.stringify(INDEX));           // a made-up score, only to see the table drawn
  scored.beside_the_paid_source = { as_of: '2026-12-07', companies: 2, company_years: 8, years_of_the_paid_source: ['2022', '2023'], lines: { revenue: { n: 8, within_1: 7, within_5: 8, within_10: 8, median: 0, as_first_filed: 1 } } };
  const with_ = F.sourcesHtml(scored);
  assert.match(with_, /Held against the paid statements source for the years it has \(2022, 2023\): 8 company-years of 2 companies/);
  assert.match(with_, /<td class="l">Revenue<\/td><td>8<\/td><td>88%<\/td><td>100%<\/td><td>100%<\/td><td>0\.00%<\/td>/);
});

test('the page has its sections, its hosts and the script, and the script keeps the data colours to itself', () => {
  ['fh-host', 'fh-form', 'fh-ticker', 'fh-tickers', 'fh-status', 'fh-tiles', 'fh-statement', 'fh-statement-count', 'fh-statement-open', 'fh-changes', 'fh-changes-count', 'fh-changes-open',
    'fh-tags', 'fh-tags-open', 'fh-index-tiles', 'fh-filter', 'fh-index', 'fh-index-count', 'fh-index-open', 'fh-sources'].forEach((id) => assert.match(PAGE, new RegExp('id="' + id + '"'), id));
  Object.keys(F.CHARTS).forEach((id) => assert.match(PAGE, new RegExp('id="fh-c-' + id + '"'), id));
  assert.deepEqual(Array.from(PAGE.matchAll(/data-jh-sec="(\d+)"/g)).map((m) => m[1]), ['1', '2', '3', '4', '5', '6', '7']);
  assert.deepEqual(Array.from(PAGE.matchAll(/data-fh-statement="([a-z_]+)"/g)).map((m) => m[1]), F.STATEMENTS.map((s) => s[0]));
  assert.match(PAGE, /<script src="\/jh-fundamentals-history\.js\?v=\d{8}[a-z]"><\/script>/);
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-fundamentals-history">/);
  assert.match(PAGE, /data-fh-axis="y" aria-pressed="true"/);
  assert.match(PAGE, /data-fh-basis="now" aria-pressed="true"/);
  assert.equal(F.INDEX, 'data/fundamentals-history.json');
  assert.equal(F.COMPANY, 'data/warm/fundamentals-history/t/');
  assert.deepEqual(F.INK, ['#c98500', '#3987e5', '#d95926']);
  assert.match(SRC, /^\/\* jh-reskin-skip/);
  assert.doesNotMatch(PAGE.replace(/table\.fh-table td\.fh-re\{[^}]*\}|\.fh-key \.fh-re-key\{[^}]*\}/g, ''), /#c98500|#3987e5|#d95926/i, 'the page styles carry no series colour but the changed-figure mark');
  assert.doesNotMatch(SRC, /innerHTML\s*=\s*[^;]*\+\s*(t|ticker|filter)\s*[+;]/, 'what a visitor types is never written as markup unescaped');
});
