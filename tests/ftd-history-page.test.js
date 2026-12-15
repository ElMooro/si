'use strict';
// Khalid, 2026-12-06: "good now extend the stock and fund to go all the way back to 1996 im more interest in the visual chart
// on number of them failing more than anything im more in gaging stress".
// The SEC's file starts on 22 March 2004 (nothing earlier was published). The record is drawn by jh-ftd-history.js on
// fails-to-deliver.html from the market-history document of justhodl-fails-to-deliver. The fixture is that document as the
// engine itself made it from the table the SEC archive's bank built (439 archives, 5,659 settlement dates, counts only).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const J = require(path.join(R, 'jh-ftd-history.js'));
const DL = require(path.join(R, 'jh-dealer-fails.js'));
const FX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'ftd-market-history.json.gz'))).toString('utf8'));
const D = FX.market, DT = D.dates, at = (d) => DT.indexOf(d);
const PAGE = fs.readFileSync(path.join(R, 'fails-to-deliver.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-ftd-history.js'), 'utf8');
const count = (text, re) => (text.match(re) || []).length;
const plain = (html) => html.replace(/<svg[\s\S]*?<\/svg>/g, ' ').replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim();

test('the document is the SEC\'s record date by date from its first date, counts only', () => {
  assert.deepEqual([DT.length, DT[0], DT[DT.length - 1], D.first, D.last, D.layer, D.engine, D.version], [5659, '2004-03-22', '2026-11-13', '2004-03-22', '2026-11-13', 'market-history', 'justhodl-fails-to-deliver', '1.3.0']);
  for (let i = 1; i < DT.length; i++) assert.ok(DT[i] > DT[i - 1], DT[i]);
  assert.deepEqual(D.series.map((s) => s.key), ['n10k', 'n', 'n5', 'n13', 'new', 'n100k', 'n1m', 'sh10k', 'usd']);
  for (const s of D.series) assert.deepEqual([D.cols[s.key].length, D.avg[s.key].length], [5659, 5659], s.key);
  for (const [name, m] of Object.entries(D.measured)) assert.deepEqual([m.level.length, m.x.length, m.rank.length], [5659, 5659, 5659], name);
  assert.deepEqual(Object.keys(D.measured), ['n10k', 'n', 'n5', 'n13', 'new', 'usd']);
  assert.deepEqual([D.cols.n10k[at('2008-09-22')], D.cols.n10k[at('2020-03-24')], D.cols.n13[at('2008-07-21')], D.cols.n10k[at('2026-11-12')]], [4198, 1775, 1427, 3108]);
  assert.deepEqual([D.cols.n[at('2008-09-15')], D.cols.n[at('2008-09-16')]], [null, 11316], 'the SEC lists every balance only from 16 September 2008');
  assert.equal(D.cols.usd[at('2007-04-05')], null, 'the files carry no price before April 2007');
  assert.equal(/cusip|isin|figi/i.test(JSON.stringify(D)), false, 'no identifier of a security');
  assert.deepEqual([D.forecast_qualified, D.investment_advice, D.quality.complete, D.quality.archives], [false, false, true, 439]);
  assert.deepEqual([FX.desk_market_history.ok, FX.desk_market_history.first, FX.desk_market_history.level, FX.desk_market_history.dates], [true, '2004-03-22', 'normal', 5659]);
});

test('a figure is written in the unit of its series', () => {
  assert.deepEqual([4198, 0, -1617, null].map((v) => J.fmt(v, 'securities')), ['4,198', '0', '−1,617', '–']);
  assert.deepEqual([7171339731, 435200000000, 380000000, -10213134965].map((v) => J.fmt(v, 'usd')), ['$7.2bn', '$435bn', '$0.38bn', '−$10.2bn']);
  assert.deepEqual([480150058, 2200000000, 9500].map((v) => J.fmt(v, 'shares')), ['480m', '2.20bn', '9,500']);
  assert.deepEqual([1.73, 0.98, 2, null].map(J.fmtTimes), ['1.73×', '0.98×', '2.00×', '–']);
  assert.equal(J.day('2008-09-22'), 'Sep 22, 2008');
  assert.deepEqual([J.rankWords(100), J.rankWords(69), J.rankWords(null)], ['the highest in five years', 'above 69% of the last five years', '']);
});

test('a range is dates of the record: all of it, since 2009, or years back from the newest date', () => {
  assert.deepEqual(J.rangeOf(DT, 'all'), [0, 5658]);
  assert.deepEqual(J.rangeOf(DT, '2009').map((i) => DT[i]), ['2009-01-02', '2026-11-13']);
  assert.deepEqual(J.rangeOf(DT, '2y').map((i) => DT[i]), ['2024-11-13', '2026-11-13']);
  assert.deepEqual(J.rangeOf(DT, '10y').map((i) => DT[i]), ['2016-11-14', '2026-11-13']);
  assert.deepEqual(J.RANGES.map((r) => r[0]), ['all', '2009', '10y', '5y', '2y', '1y']);
  assert.deepEqual(J.span(DT, '2008-09-15', '2008-10-10').map((i) => DT[i]), ['2008-09-15', '2008-10-10']);
  assert.equal(J.span(DT, '2030-01-01', '2030-02-01'), null);
});

test('the value axis: even steps from zero, or proportional on 1, 2 and 5', () => {
  assert.deepEqual(J.axis([600, 4198], false), { log: false, min: 0, max: 5000, ticks: [0, 1000, 2000, 3000, 4000, 5000] });
  assert.deepEqual(J.axis([600, 4198], true), { log: true, min: 500, max: 5000, ticks: [500, 1000, 2000, 5000] });
  assert.deepEqual(J.axis([24, 1427], true).ticks, [20, 50, 100, 200, 500, 1000, 2000]);
  assert.deepEqual(J.axis([], true), { log: true, min: 1, max: 1, ticks: [] });
  assert.deepEqual(J.SCALES.map((s) => s[0]), ['log', 'even']);
});

test('the long chart: each date, the month\'s level, every named stretch shaded, the alarm strip under it', () => {
  const out = J.longChart(D, { series: 'n10k', range: 'all', log: true, show: 'both' });
  assert.deepEqual([out.geo.i0, out.geo.i1, out.unit, out.measured, out.off], [0, 5658, 'securities', true, 0]);
  assert.equal(count(out.svg, /class="fh-day"/g), 1);
  assert.equal(count(out.svg, /class="fh-month"/g), 1);
  assert.equal(count(out.svg, /class="dlf-band"/g), 16, 'a band a named stretch');
  assert.equal(out.labels.length, 16, 'and every one is named above the plot');
  assert.equal(count(out.svg, /class="dlf-mark"/g), 4);
  const runs = J.levelRuns(D.measured.n10k.level, 0, 5658);
  assert.equal(count(out.svg, /class="dlf-alarm"/g), runs.length);
  assert.ok(runs.length >= 12 && runs.every((r) => r[2] >= 1 && r[2] <= 2), 'the count at 10,000 shares or more has never reached extreme');
  assert.ok(out.svg.includes('fh-hit') && out.svg.includes('dlf-cross'));
  assert.equal(count(J.longChart(D, { series: 'n10k', range: 'all', log: true, show: 'avg' }).svg, /class="fh-day"/g), 0);
  assert.equal(count(J.longChart(D, { series: 'n10k', range: 'all', log: true, show: 'day' }).svg, /class="fh-month"/g), 0);
  // a series the engine does not grade carries no alarm strip, and says so by drawing none
  const big = J.longChart(D, { series: 'n1m', range: 'all', log: true, show: 'both' });
  assert.deepEqual([big.measured, count(big.svg, /class="dlf-alarm"/g), count(big.svg, /class="fh-month"/g)], [false, 0, 1]);
  // all securities: nothing is drawn before the SEC listed them
  const all = J.longChart(D, { series: 'n', range: 'all', log: false, show: 'day' });
  const first = /class="fh-day" d="M([\d.]+) /.exec(all.svg);
  assert.ok(+first[1] > 62 + 1102 * (at('2008-09-16') - 1) / 5658, 'the line starts at 16 September 2008');
  // a zoom takes exactly its dates
  const z = J.longChart(D, { series: 'n13', zoom: [at('2008-03-17'), at('2009-04-15')], log: true, show: 'both' });
  assert.deepEqual([z.geo.i0, z.geo.i1, z.labels], [at('2008-03-17'), at('2009-04-15'), ['bear2008', 'jul2008', 'lehman2008']]);
});

test('a date far off an even scale is drawn to the top edge with its figure, and never on a proportional scale', () => {
  const two = J.rangeOf(DT, '2y');
  const off = J.offScale(D.cols.n10k, D.avg.n10k, two[0], two[1], false);
  assert.deepEqual([off.at.map((i) => DT[i]), DT[off.top]], [['2026-11-12'], '2026-11-12'], 'the day after Veterans Day: two days\' trades settled together');
  const out = J.longChart(D, { series: 'n10k', range: '2y', log: false, show: 'both' });
  assert.equal(out.off, 1);
  assert.ok(out.svg.includes('3,108 ↑') && count(out.svg, /class="fh-off"/g) === 1);
  assert.ok(out.axis.max <= 2500, 'the rest of the two years stays readable');
  const usd = J.longChart(D, { series: 'usd', range: '2y', log: false, show: 'both' });
  assert.ok(usd.svg.includes('$435bn ↑') && usd.axis.max <= 25e9);
  assert.equal(J.longChart(D, { series: 'usd', range: '2y', log: true, show: 'both' }).off, 0);
  assert.equal(J.offScale(D.cols.n10k, D.avg.n10k, 0, 5658, false), null, 'over the whole record nothing stands off the scale');
  assert.equal(J.offScale(D.cols.n10k, D.avg.n10k, two[0], two[1], true), null);
});

test('the time axis names years at their first date, months when the range is short, and never two labels on top of each other', () => {
  const xOf = (i0, i1) => (i) => 62 + (i - i0) / (i1 - i0) * 1102;
  const all = J.timeLabels(DT, 0, 5658, 14, xOf(0, 5658), 46);
  assert.deepEqual(all.map((t) => t.text), ['Mar 2004', '2006', '2008', '2010', '2012', '2014', '2016', '2018', '2020', '2022', '2024', '2026']);
  const two = J.rangeOf(DT, '2y');
  const short = J.timeLabels(DT, two[0], two[1], 14, xOf(two[0], two[1]), 46);
  assert.deepEqual(short.map((t) => t.text), ['Nov 2024', '2025', 'Apr', 'Jul', 'Oct', '2026', 'Apr', 'Jul', 'Oct']);
  for (const list of [all, short]) for (let i = 1; i < list.length; i++) assert.ok(list[i].x - list[i - 1].x >= 46 * 0.4, list[i].text);
  for (const t of J.yearTicks(DT, 0, 5658, 14)) assert.notEqual(DT[t[0] - 1].slice(0, 4), t[1], 'a year is named at its first settlement date');
});

test('the line under the chart says a date as the document has it', () => {
  const lehman = plain(J.readDay(D, 'n10k', at('2008-09-22')));
  assert.equal(lehman, 'Sep 22, 2008 failing 10,000 shares or more 4,198 the month’s level 3,161 · 1.00× normal · rank 88 Normal Lehman and the short-sale ban');
  const covid = plain(J.readDay(D, 'n13', at('2020-04-03')));
  assert.ok(covid.startsWith('Apr 3, 2020 failing 13 dates in a row 82 ') && covid.includes('the month’s level 71 · 2.08× normal · rank 98') && covid.endsWith('Extreme'), covid);
  const early = plain(J.readDay(D, 'n', at('2005-06-01')));
  assert.equal(early, 'Jun 1, 2005 all securities failing – not measured');
  assert.ok(plain(J.readDay(D, 'n1m', at('2026-11-13'))).startsWith('Nov 13, 2026 failing a million shares or more 70 the month’s level'));
});

test('the gauge: a tile a count, the level written out, and why', () => {
  const html = J.nowHtml(D);
  assert.equal(count(html, /class="ftd-tile dlf-tile fh-tile"/g), 6);
  assert.deepEqual([...html.matchAll(/data-series="(\w+)"/g)].map((m) => m[1]), ['n10k', 'n5', 'n13', 'new', 'n', 'usd']);
  const text = plain(html);
  assert.ok(text.includes('Failing 10,000 shares or more Normal 1,491 ▼ −1,617 on the date before the month’s level 1,121 · 0.98× normal · above 69% of the last five years chart since 2004'), text.slice(0, 400));
  assert.ok(text.includes('All securities failing Normal 7,583') && text.includes('chart since 2008'));
  assert.ok(text.includes('Dollars failing Normal $7.2bn') && text.includes('chart since 2007'));
  assert.equal(count(html, /class="dlf-meter"/g), 6);
  // the meter is drawn on the steps of what is counted
  const securities = J.meter(1.3, D.rules.steps.securities), usd = J.meter(1.3, D.rules.steps.usd);
  assert.ok(securities.includes('>1.5×<') && securities.includes('>2×<') && !securities.includes('>3×<'));
  assert.ok(usd.includes('>2×<') && usd.includes('>3×<'));
  assert.ok(J.meter(null, D.rules.steps.securities).includes('not measured'));
  const status = plain(J.statusHtml(D));
  assert.equal(status, 'The SEC’s newest settlement date is Nov 13, 2026 . 5,659 settlement dates since Mar 22, 2004, the SEC’s first. Stress in the count of fails now: Normal .');
  const late = plain(J.statusHtml({ ...D, quality: { late: true, days_old: 68 }, headline: { level: 'high', above_normal: [{ name: 'Failing 13 dates in a row', level: 'high' }] } }));
  assert.ok(late.includes('late : 68 days old') && late.includes('High') && late.includes('Above normal: Failing 13 dates in a row High'), late);
  assert.equal(plain(J.teaser(FX.desk_market_history)), 'since 2004 · stress Normal');
  assert.equal(J.teaser({ ok: false }), '');
});

test('each crisis: its card, and the table of which count moved', () => {
  const ep = Object.fromEntries(D.episodes.map((e) => [e.id, e]));
  assert.equal(D.episodes.length, 16);
  assert.deepEqual(Object.keys(J.SHORT).sort(), Object.keys(ep).sort(), 'a short name for every stretch');
  const covid = J.episodeCard(D, ep.mar2020, 'n10k');
  assert.ok(covid.includes('data-ep="mar2020"') && covid.includes('data-level="high"') && covid.includes('data-fhzoom="mar2020"'));
  assert.ok(plain(covid).includes('March 2020 crash High Mar 9, 2020 to Mar 27, 2020 Most on one date: 1,775 on Mar 24, 2020. The month’s level reached 1.73× normal. Four market-wide trading halts'), plain(covid));
  const lehman = plain(J.episodeCard(D, ep.lehman2008, 'n10k'));
  assert.ok(lehman.includes('Most on one date: 4,198 on Sep 22, 2008. The month’s level reached 1.04× normal: no alarm on these dates.'), lehman);
  assert.ok(plain(J.episodeCard(D, ep.jul2008, 'n13')).includes('Most on one date: 1,427 on Jul 21, 2008'));
  const before = plain(J.episodeCard(D, ep.aug2007, 'n'));
  assert.equal(before, 'August 2007 quant unwind Aug 6, 2007 to Aug 17, 2007 All securities failing was not published then (it starts on Sep 16, 2008).');
  const table = J.crisisTable(D);
  assert.equal(count(table, /<tr>/g), 17);
  assert.equal(count(table, /data-fhzoom=/g), 16);
  assert.ok(plain(table).includes('March 2020 crash Mar 9, 2020 – Mar 27, 2020 1,775 1.73× 382 2.19× 82 2.20×'), plain(table).slice(0, 500));
  assert.equal(count(table, /class="dlf-na"/g), 4 + 1, 'all securities before September 2008 (four stretches), dollars before April 2007 (one)');
});

test('every alarm listed: by level and series, sorted either way', () => {
  const all = J.alarmRows(D, 1, 'all');
  assert.equal(all.length, D.alarms.length);
  assert.deepEqual([J.alarmRows(D, 2, 'all').length, J.alarmRows(D, 3, 'all').length, J.alarmRows(D, 1, 'n10k').length, J.alarmRows(D, 2, 'n10k').length], [15, 3, 12, 3]);
  const worst = J.sortRows(J.alarmRows(D, 1, 'n10k'), 'peak_x', -1)[0];
  assert.deepEqual([worst.from, worst.to, worst.level, worst.peak_x, worst.peak, worst.peak_date], ['2020-03-11', '2020-07-17', 2, 1.73, 1775, '2020-03-24']);
  assert.equal(J.sortRows(all, 'from', 1)[0].from <= J.sortRows(all, 'from', 1)[1].from, true);
  const html = J.alarmsTable(J.sortRows(all, 'from', -1), { sort: 'from', dir: -1 }, 40);
  assert.equal(count(html, /<tr data-series=/g), 40);
  assert.equal(count(html, /data-fhsort=/g), J.ALARM_COLS.length);
  assert.ok(html.includes('aria-sort="descending"'));
  assert.equal(count(J.alarmsTable(all, { sort: 'from', dir: -1 }), /<tr data-series=/g), all.length, 'Show all opens the whole list');
  assert.ok(plain(J.alarmsTable([worst], { sort: 'from', dir: -1 })).includes('Failing 10,000 shares or more Mar 11, 2020 Jul 17, 2020 90 High 1.73× 100 1,775 Mar 24, 2020'));
});

test('every settlement date, newest first, and the saved file carries all of them', () => {
  assert.equal(J.dayRows(D, '').length, 5659);
  assert.equal(DT[J.dayRows(D, '')[0]], '2026-11-13');
  assert.deepEqual(J.dayRows(D, '2008-09').map((i) => DT[i]).slice(-1), ['2008-09-02']);
  assert.equal(J.dayRows(D, '2008').length, 251);
  assert.deepEqual(J.dayRows(D, 'sep 22, 2008').map((i) => DT[i]), ['2008-09-22']);
  const html = J.daysTable(D, J.dayRows(D, '2008-09-22'));
  assert.equal(plain(html).endsWith('Sep 22, 2008 4,198 11,133 2,008 1,257 949 1,204 142 1.14bn $15.7bn Normal'), true, plain(html).slice(-200));
  assert.equal(count(J.daysTable(D, J.dayRows(D, ''), 60), /<tr><td/g), 60);
  const csv = J.csv(D).trim().split('\n');
  assert.equal(csv.length, 5660);
  assert.equal(csv[0], 'settlement_date,n10k,n,n5,n13,new,n100k,n1m,sh10k,usd,month_level_n10k,times_normal_n10k,five_year_rank_n10k,level_n10k');
  assert.equal(csv[1], '2004-03-22,2771,,,,,768,116,771830516,,,,,');
  assert.ok(csv[1 + at('2020-03-24')].startsWith('2020-03-24,1775,') && csv[1 + at('2020-03-24')].endsWith(',high'));
  assert.deepEqual(J.DAY_FIELDS, D.series.map((s) => s.key));
});

test('colours are measurements: one palette slot for the line, the dealers view\'s four levels, each with its word', () => {
  assert.deepEqual(J.LEVELS, DL.LEVELS, 'one language of alarm on both views');
  assert.ok(SRC.includes('var LINE = "#3987e5"'));
  assert.ok(SRC.split('\n')[0].includes('jh-reskin-skip'));
  assert.ok(J.chip(2).includes('High') && J.chip(2).includes('data-level="high"') && J.chip(null).includes('not measured'));
  assert.equal(/[\w.+-]+\x40[\w-]+\.[\w.-]+/.test(SRC), false);
});

test('this script never speaks in the other two scripts\' controls: its buttons carry data-fh* only', () => {
  const made = [...SRC.matchAll(/data-([a-z-]+)=/g)].map((m) => m[1]);
  const controls = new Set(made.filter((a) => !['level', 'series', 'ep', 'for'].includes(a)));
  for (const a of controls) assert.ok(a.startsWith('fh'), a);
  for (const taken of ['data-cls=', 'data-scale=', 'data-sort=', 'data-metric=', 'data-board=', 'data-sym=', 'data-dlview=', 'data-dlcls=', 'data-dlsort=', 'data-dlzoom=', 'data-dlopen=']) assert.equal(SRC.includes(taken), false, taken);
});

test('the page: the gauge and the long chart right under At a glance, the desk and the dealers view as they were', () => {
  const ids = [...new Set([...SRC.matchAll(/\$\("([\w-]+)"\)/g)].map((m) => m[1]))];
  for (const id of ids) assert.ok(PAGE.includes('id="' + id + '"'), 'the page has #' + id);
  assert.deepEqual([...PAGE.matchAll(/<section id="([\w-]+)" data-jh-sec="(\d+)" data-ftd-view="equity-history">/g)].map((m) => [m[1], +m[2]]),
    [['s-fh-now', 15], ['s-fh-long', 16], ['s-fh-crises', 17], ['s-fh-alarms', 18], ['s-fh-days', 19]]);
  const order = [...PAGE.matchAll(/<section id="([\w-]+)"/g)].map((m) => m[1]);
  assert.deepEqual(order, ['s-symbol', 's-glance', 's-fv-pd', 's-fv-pdchart', 's-fv-pdmix', 's-fv-pdheat', 's-fh-now', 's-fh-long', 's-fv-stress', 's-fh-crises', 's-fh-alarms', 's-totals', 's-fv-mix', 's-fv-top', 's-boards', 's-all', 's-fh-days', 's-method',
    's-dl-now', 's-dl-long', 's-dl-map', 's-dl-crises', 's-dl-alarms', 's-dl-daily', 's-dl-weeks', 's-dl-method']);
  // the desk's own six and the dealers' eight are written exactly as before
  assert.deepEqual([...PAGE.matchAll(/<section id="([\w-]+)" data-jh-sec="(\d+)">/g)].map((m) => [m[1], +m[2]]),
    [['s-symbol', 1], ['s-glance', 2], ['s-totals', 3], ['s-boards', 4], ['s-all', 5], ['s-method', 6]]);
  assert.equal(count(PAGE, /data-ftd-view="dealers" hidden>/g), 8);
  // the switch hides a section only when it says it belongs to the dealers view: these stay with the stocks and funds
  assert.ok(/getAttribute\("data-ftd-view"\) === "dealers"/.test(fs.readFileSync(path.join(R, 'jh-dealer-fails.js'), 'utf8')));
  assert.ok(PAGE.includes('<script src="/jh-ftd-history.js?v='));
  assert.ok(PAGE.indexOf('jh-fails-to-deliver.js?v') < PAGE.indexOf('jh-dealer-fails.js?v') && PAGE.indexOf('jh-dealer-fails.js?v') < PAGE.indexOf('jh-ftd-history.js?v'));
  assert.ok(PAGE.includes('window.JHFtdHistory.mount(window)') && PAGE.includes('S.desk.market_history'));
  assert.ok(PAGE.includes('id="fh-teaser"'));
  assert.equal(J.KEY, 'data/fails-to-deliver/market-history.json');
});

test('no address moves: the site\'s section list keeps the numbers this page showed, and the new sections take the next ones', () => {
  // The numbers a reader sees come from config/section-registry.json (append-only), not from the page's own order. Its
  // nightly crawl had numbered five blocks; the others showed 6, 7 and 8..15 on the live page (ops 7244, 2026-12-06).
  // They are on record now, so a section added later can never take one of them.
  const reg = JSON.parse(fs.readFileSync(path.join(R, 'config', 'section-registry.json'), 'utf8')).pages['fails-to-deliver'];
  const n = Object.fromEntries(reg.sections.map((s) => [s.key, +s.n]));
  assert.deepEqual([n['s-glance'], n['s-totals'], n['s-boards'], n['s-method']], [1, 2, 3, 4]);
  assert.deepEqual([n['s-symbol'], n['s-all']], [6, 7]);
  assert.deepEqual(['s-dl-now', 's-dl-long', 's-dl-map', 's-dl-crises', 's-dl-alarms', 's-dl-daily', 's-dl-weeks', 's-dl-method'].map((k) => n[k]), [8, 9, 10, 11, 12, 13, 14, 15]);
  assert.deepEqual(['s-fh-now', 's-fh-long', 's-fh-crises', 's-fh-alarms', 's-fh-days'].map((k) => n[k]), [16, 17, 18, 19, 20]);
  assert.equal(new Set(Object.values(n)).size, reg.sections.length, 'no number twice');
  assert.ok(reg.next >= 21);
});
