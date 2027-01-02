'use strict';
// Khalid, 2026-12-03: "add also treasuries and primary dealers fails to receive and fails to deliver ... and go back with all the
// data to 1996 so we can clearly see what happen during crisis also implement great visuals for easy data analysis and early
// detection of anomalies and crisis".
// The view is drawn by jh-dealer-fails.js on fails-to-deliver.html from the dealers document of justhodl-fails-to-deliver. The
// fixture is that document as the engine itself made it from the New York Fed's history (July 1990 to 2026-11-25).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const J = require(path.join(R, 'jh-dealer-fails.js'));
const FX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'dealer-fails.json.gz'))).toString('utf8'));
const D = FX.dealers, W = D.weeks, at = (d) => W.indexOf(d);
const PAGE = fs.readFileSync(path.join(R, 'fails-to-deliver.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-dealer-fails.js'), 'utf8');
const count = (text, re) => (text.match(re) || []).length;
const plain = (html) => html.replace(/<svg[\s\S]*?<\/svg>/g, ' ').replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim();

test('the document is the New York Fed\'s history week by week from July 1990', () => {
  assert.equal(W.length, 1900);
  assert.deepEqual([W[0], W[W.length - 1], D.as_of, D.unit], ['1990-07-04', '2026-11-25', '2026-11-25', 'usd_mn']);
  for (let i = 1; i < W.length; i++) assert.equal((Date.parse(W[i]) - Date.parse(W[i - 1])) / 864e5, 7, W[i]);
  for (const [name, values] of Object.entries(D.cols)) assert.equal(values.length, W.length, name);
  for (const [name, m] of Object.entries(D.measured)) assert.deepEqual([m.level.length, m.x.length, m.normal.length, m.rank.length], [1900, 1900, 1900, 1900], name);
  assert.deepEqual([D.cols['treasury.deliver'][at('2008-10-22')], D.cols['treasury.deliver'][at('2001-09-19')], D.cols['mbs.deliver'][at('2010-11-17')]], [2683588, 1330120, 1225409]);
  assert.equal(D.cols['corporate.deliver'][at('2001-06-27')], null, 'corporate fails are collected from July 2001');
  assert.equal(D.cols['tips.deliver'][at('2013-03-27')], null);
  assert.deepEqual(D.classes.map((c) => c.key), ['treasury', 'agency', 'mbs', 'corporate', 'all']);
  assert.equal(D.forecast_qualified, false);
});

test('amounts are written in billions, times normal with its sign, dates as dates', () => {
  assert.deepEqual([2683588, 79092, 379, 0, -6800, null].map(J.fmtBn), ['$2,684bn', '$79.1bn', '$0.38bn', '$0.00bn', '−$6.8bn', '–']);
  assert.deepEqual([40.12, 9.76, 0.86, 2, null].map(J.fmtTimes), ['40.1×', '9.76×', '0.86×', '2.00×', '–']);
  assert.equal(J.day('2008-10-22'), 'Oct 22, 2008');
  assert.equal(J.rankWords(100), 'the highest in five years');
  assert.equal(J.rankWords(21), 'above 21% of the last five years');
  assert.equal(J.rankWords(null), 'no five-year rank yet');
  assert.deepEqual([J.reason(40.12, 100, 3), J.reason(1.6, 100, 2), J.reason(1.3, 96, 1), J.reason(1.2, 50, 0)], ['40.1×', '5-year high', 'top 4%', '1.20×']);
});

test('a range is weeks of the document, and two dates take exactly the weeks between them', () => {
  assert.deepEqual(J.rangeOf(W, 'all'), [0, 1899]);
  assert.equal(W[J.rangeOf(W, '1996')[0]], '1996-01-03');
  assert.deepEqual(J.rangeOf(W, '5y'), [1899 - 260, 1899]);
  assert.deepEqual(J.span(W, '2008-09-03', '2008-12-31').map((i) => W[i]), ['2008-09-03', '2008-12-31']);
  assert.deepEqual(J.span(W, '2008-09-04', '2008-09-09'), null, 'no report week ends inside those days');
  assert.deepEqual(J.rangeOf(W, '2008-09-03..2008-12-31').map((i) => W[i]), ['2008-09-03', '2008-12-31']);
  assert.equal(J.rangeOf(W, '2008-10-22..2008-10-22')[1] - J.rangeOf(W, '2008-10-22..2008-10-22')[0], 8, 'a single week opens with room around it');
  assert.deepEqual(J.rangeOf(W, 'nonsense'), [0, 1899]);
});

test('the page\'s own four-week average is the engine\'s', () => {
  for (const c of D.classes) for (const [side] of J.SIDES) {
    const avg = J.average4(D.cols[c.key + '.' + side]);
    assert.equal(Math.round(avg[avg.length - 1]), c[side].average_usd_mn, c.key + ' ' + side);
  }
  assert.deepEqual(J.average4([4, 8, null, 4, 4, 4, 8]), [null, null, null, null, null, null, 5]);
});

test('the alarm levels drawn are the engine\'s, week for week', () => {
  const lv = D.measured['treasury.deliver'].level;
  const runs = J.levelRuns(lv, 0, lv.length - 1);
  assert.equal(runs.reduce((n, r) => n + r[1] - r[0] + 1, 0), count(lv, /[123]/g));
  for (const [a, b, level] of runs) for (let i = a; i <= b; i++) assert.equal(lv.charAt(i), String(level));
  assert.deepEqual([lv.charAt(at('2008-10-22')), lv.charAt(at('2001-09-19')), lv.charAt(at('2026-11-25')), lv.charAt(0)], ['3', '3', '0', '-']);
  const both = J.classLevels(D, 'corporate');
  assert.equal(both.length, 1900);
  assert.equal(both.charAt(at('2026-11-25')), '2', 'the higher of the two sides: to deliver is high, to receive elevated');
  assert.equal(both.charAt(at('1995-01-04')), '-');
  for (const i of [at('2008-10-22'), at('2020-04-01'), at('2010-11-24')]) {
    const d = D.measured['mbs.deliver'].level.charAt(i), r = D.measured['mbs.receive'].level.charAt(i);
    assert.equal(J.classLevels(D, 'mbs').charAt(i), String(Math.max(+d, +r)));
  }
});

test('the long chart: two lines, every named crisis shaded, the alarm strip under it', () => {
  const c = J.longChart(D, { cls: 'treasury', sides: ['deliver', 'receive'], range: 'all', log: true });
  assert.equal(count(c.svg, /class="dlf-line"/g), 2);
  assert.equal(count(c.svg, /class="dlf-band"/g), D.episodes.length);
  assert.equal(count(c.svg, /class="dlf-mark"/g), 4);
  assert.deepEqual(c.axis, { log: true, min: 1000, max: 3000000, ticks: [1000, 10000, 100000, 1000000, 3000000] });
  assert.deepEqual(c.geo, { W: 1180, L: 62, pw: 1102, i0: 0, i1: 1899 });
  const strip = J.levelRuns(J.classLevels(D, 'treasury'), 0, 1899);
  assert.equal(count(c.svg, /class="dlf-alarm"/g), strip.length, 'the strip is the class\'s level week by week: the higher of its two sides');
  const tall = (level) => +new RegExp('class="dlf-alarm" data-level="' + level + '"[^>]* height="([\\d.]+)"').exec(c.svg)[1];
  assert.ok(tall(1) < tall(2) && tall(2) < tall(3), 'the higher the level the taller its mark, so a level is never colour alone');
  assert.ok(c.labels.includes('gfc2008') && c.labels.includes('sep2001') && c.labels.includes('ltcm1998'));
  assert.ok(c.svg.includes('<title>Lehman / global financial crisis</title>'));
  const one = J.longChart(D, { cls: 'corporate', sides: ['deliver'], range: '5y', log: false });
  assert.equal(count(one.svg, /class="dlf-line"/g), 1);
  assert.equal(one.axis.log, false);
  assert.equal(one.axis.min, 0);
  assert.ok(one.axis.max >= 77636, 'the axis holds the largest week shown');
  assert.equal(count(one.svg, /class="dlf-mark"/g), 0, 'no rule changed in the last five years');
  assert.deepEqual(one.labels, ['aut2022', 'mar2023', 'oct2025', 'ye2025']);
  const smooth = J.longChart(D, { cls: 'treasury', sides: ['deliver'], range: '2008-09-03..2008-12-31', log: false, smooth: true });
  assert.deepEqual([smooth.geo.i0, smooth.geo.i1].map((i) => W[i]), ['2008-09-03', '2008-12-31']);
  assert.ok(smooth.axis.max < 2683588 && smooth.axis.max >= 2000000, 'four weeks averaged, not the single largest week');
});

test('the time axis names years at their first week, months when the range is short, and never two labels on top of each other', () => {
  const xOf = (i0, i1) => (i) => 62 + (i - i0) / (i1 - i0) * 1102;
  const all = J.timeLabels(W, 0, 1899, 14, xOf(0, 1899), 46);
  assert.deepEqual(all.map((t) => t.text), ['Jul 1990', '1995', '2000', '2005', '2010', '2015', '2020', '2025']);
  assert.equal(W[all[1].i], '1995-01-04');
  const [a, b] = J.rangeOf(W, '5y'), five = J.timeLabels(W, a, b, 14, xOf(a, b), 46);
  assert.deepEqual(five.map((t) => t.text), ['2022', '2023', '2024', '2025', '2026'], 'a year that begins a few weeks in names the left edge by itself');
  const [c, d] = J.rangeOf(W, '2008-03-19..2009-07-01'), zoom = J.timeLabels(W, c, d, 14, xOf(c, d), 46).map((t) => t.text);
  assert.deepEqual(zoom, ['Apr 2008', 'Jul', 'Oct', '2009', 'Apr', 'Jul'], 'a month that opens the axis says its year');
  for (const set of [all, five]) for (let i = 1; i < set.length; i++) assert.ok(set[i].x - set[i - 1].x >= 18, 'apart');
  assert.deepEqual(J.yearTicks(W, 0, 60, 14), [[W.indexOf('1991-01-02'), '1991']]);
});

test('labels above the chart never overlap, and one that fits nowhere is left out', () => {
  const placed = J.placeLabels([{ id: 'a', x: 100, w: 60, text: 'a' }, { id: 'b', x: 120, w: 60, text: 'b' }, { id: 'c', x: 130, w: 60, text: 'c' }, { id: 'd', x: 140, w: 60, text: 'd' }, { id: 'e', x: 400, w: 60, text: 'e' }], 3, 0, 1000);
  assert.deepEqual(placed.map((l) => [l.id, l.row]), [['a', 0], ['b', 1], ['c', 2], ['e', 0]]);
  for (const row of [0, 1, 2]) {
    const on = placed.filter((l) => l.row === row).sort((x, y) => x.x - y.x);
    for (let i = 1; i < on.length; i++) assert.ok(on[i].x >= on[i - 1].x + on[i - 1].w + 6);
  }
  assert.equal(J.placeLabels([{ id: 'z', x: 990, w: 80, text: 'z' }], 3, 0, 1000)[0].x, 920, 'kept inside the chart');
});

test('the line under the chart says a week as the document has it', () => {
  const lehman = plain(J.readWeek(D, 'treasury', at('2008-10-22')));
  for (const part of ['Week to Oct 22, 2008', 'to deliver $2,684bn', '4 weeks 40.1× normal', 'to receive $2,628bn', 'Extreme', 'Lehman / global financial crisis']) assert.ok(lehman.includes(part), part + ' in: ' + lehman);
  const quiet = plain(J.readWeek(D, 'treasury', at('2026-11-25')));
  assert.ok(quiet.includes('$79.1bn') && quiet.includes('0.86× normal') && quiet.includes('Normal') && !quiet.includes('Lehman'));
  const map = plain(J.readMap(D, at('2008-10-22')));
  assert.ok(map.includes('Treasuries Extreme') && map.includes('Agency debt High') && map.includes('Corporate Normal'), map);
});

test('this week: a tile a class, the level written out, and why', () => {
  const html = J.nowHtml(D);
  assert.equal(count(html, /class="ftd-tile dlf-tile"/g), 5);
  const tiles = html.split('<div class="ftd-tile dlf-tile"').slice(1);
  const corp = tiles.find((t) => t.includes('data-class="corporate"')), tsy = tiles.find((t) => t.includes('data-class="treasury"'));
  assert.ok(corp.includes('data-level="high"') && plain(corp).includes('High'));
  for (const part of ['$52.8bn', '$39.4bn', '1.82×', 'the highest in five years', 'Above normal for 4 weeks.', 'chart since 2001']) assert.ok(plain(corp).includes(part), part);
  assert.ok(tsy.includes('data-level="normal"') && plain(tsy).includes('$79.1bn') && plain(tsy).includes('chart since 1990'));
  assert.equal(count(html, /class="dlf-meter"/g), 10, 'a meter a side');
  const status = plain(J.statusHtml(D));
  assert.ok(status.startsWith('Week to Nov 25, 2026 is the newest the New York Fed has published.') && status.includes('1,900 weeks since Jul 4, 1990') && status.includes('Above normal now: Corporate High'), status);
  assert.ok(plain(J.statusHtml({ ...D, quality: { late: true, days_old: 30 } })).includes('30 days old: later than usual'));
  assert.equal(plain(J.teaser(FX.desk_dealers)), 'week to Nov 25, 2026 · Corporate High');
  assert.equal(J.teaser(null), 'New York Fed, weekly since 1990');
  assert.equal(J.teaser({ ok: false, reason: 'KeyError' }), 'New York Fed, weekly since 1990');
  assert.ok(J.meter(40).includes('aria-label="40.0× normal"') && J.meter(null).includes('not measured'));
});

test('the alarm map: a row a class, lit where the engine says so', () => {
  const m = J.alarmMap(D, 'all');
  assert.equal(count(m.svg, /class="dlf-rowname"/g), 5);
  const cells = D.classes.reduce((n, c) => n + J.levelRuns(J.classLevels(D, c.key), 0, 1899).length, 0);
  assert.equal(count(m.svg, /class="dlf-cell"/g), cells);
  const recent = J.alarmMap(D, '2y');
  assert.ok(count(recent.svg, /class="dlf-cell"/g) < cells / 5);
  assert.ok(recent.svg.includes('data-class="corporate" data-level="2"'), 'corporate is high at the end of the last two years');
});

test('each crisis: its card, and the table of which class moved', () => {
  const by = Object.fromEntries(D.episodes.map((e) => [e.id, e]));
  assert.equal(D.episodes.length, 21);
  for (const e of D.episodes) assert.ok(J.SHORT[e.id], e.id + ' has a short name for the chart');
  const card = J.episodeCard(D, by.gfc2008, 'treasury'), text = plain(card);
  assert.ok(card.includes('data-level="extreme"') && card.includes('<svg class="ftd-chart dlf-mini"'));
  for (const part of ['Lehman / global financial crisis', 'Extreme', 'Sep 17, 2008 to Dec 31, 2008', '$2,684bn to Oct 22, 2008', '49.7 times the usual week of the year before',
    'The four-week average reached 40.1× normal, a five-year high', 'above normal from Sep 3, 2008 to Dec 31, 2008']) assert.ok(text.includes(part), part + ' in: ' + text);
  assert.ok(plain(J.episodeCard(D, by.y2k1999, 'treasury')).includes('It stayed at its normal level.'));
  assert.ok(plain(J.episodeCard(D, by.ltcm1998, 'corporate')).includes('Not collected for this class in those weeks.'));
  assert.ok(J.episodeCard(D, by.aug2007, 'corporate').includes('data-level="high"'), 'the class that moved in August 2007');
  const table = J.crisisTable(D);
  assert.equal(count(table, /<tr>/g), 22);
  assert.equal(count(table, /not collected/g), 8, 'corporate and all four, in the four stretches before July 2001');
  const row = table.split('<tr>').find((r) => r.includes('Late 2010 agency MBS fails'));
  assert.ok(plain(row).includes('5-year high $1,225bn'), plain(row));
});

test('every alarm listed: by level and class, sorted either way', () => {
  assert.deepEqual([J.alarmRows(D, 1).length, J.alarmRows(D, 2).length, J.alarmRows(D, 3).length], [D.alarms.length, D.alarms.filter((a) => a.level >= 2).length, D.alarms.filter((a) => a.level === 3).length]);
  assert.ok(J.alarmRows(D, 2).length > 50 && J.alarmRows(D, 3).length >= 10);
  assert.ok(J.alarmRows(D, 1, 'corporate').every((r) => r.cls === 'corporate'));
  assert.equal(J.alarmRows(D, 1, 'any').length, D.alarms.length);
  const newest = J.alarmRows(D, 2)[0];
  assert.deepEqual([newest.name, newest.side, newest.from, newest.to, newest.level, newest.high], ['Corporate', 'deliver', '2026-11-04', '2026-11-25', 2, true]);
  const top = J.sortRows(J.alarmRows(D, 1), 'x', -1)[0];
  assert.deepEqual([top.name, top.side, top.from, top.to, top.x, top.top, top.top_week], ['Treasuries', 'deliver', '2008-09-03', '2008-12-31', 40.12, 2683588, '2008-10-22']);
  const up = J.sortRows(J.alarmRows(D, 1), 'weeks', 1), down = J.sortRows(J.alarmRows(D, 1), 'weeks', -1);
  assert.ok(up[0].weeks <= up[up.length - 1].weeks && down[0].weeks >= down[down.length - 1].weeks);
  assert.deepEqual(J.sortRows([{ x: null }, { x: 2 }, { x: 5 }], 'x', -1).map((r) => r.x), [5, 2, null]);
  assert.deepEqual(J.sortRows([{ x: null }, { x: 2 }, { x: 5 }], 'x', 1).map((r) => r.x), [2, 5, null], 'a missing figure sorts last both ways');
  const html = J.alarmsTable(J.alarmRows(D, 3), { sort: 'from', dir: -1 }, 0);
  assert.equal(count(html, /<tr>/g), J.alarmRows(D, 3).length + 1);
  assert.equal(count(html, /data-dlsort="/g), J.ALARM_COLS.length);
  assert.equal(count(J.alarmsTable(J.alarmRows(D, 1), { sort: 'from', dir: -1 }, 60), /<tr>/g), 61, 'the first sixty, the rest one click away');
});

test('every week, newest first, and the saved file carries all of them', () => {
  assert.equal(J.weekRows(D, '').length, 1900);
  assert.equal(W[J.weekRows(D, '')[0]], '2026-11-25');
  assert.equal(J.weekRows(D, '2008').length, 53);
  assert.deepEqual(J.weekRows(D, 'oct 22, 2008').map((i) => W[i]), ['2008-10-22']);
  assert.equal(count(J.weeksTable(D, J.weekRows(D, ''), 104), /<tr><td/g), 104);
  const year = J.weeksTable(D, J.weekRows(D, '2008'), 0);
  assert.equal(count(year, /<tr><td/g), 53);
  assert.ok(plain(year).includes('Oct 22, 2008 $2,684bn $2,628bn $57.4bn $49.9bn $80.6bn $91.3bn $22.1bn $20.4bn $2,844bn $2,789bn Extreme'), plain(year).slice(0, 400));
  const lines = J.csv(D).trim().split('\n');
  assert.equal(lines.length, 1901);
  assert.ok(lines[0].startsWith('week_to,treasury_deliver_usd_mn,treasury_receive_usd_mn,agency_deliver_usd_mn,agency_receive_usd_mn,mbs_deliver_usd_mn,mbs_receive_usd_mn,corporate_deliver_usd_mn,corporate_receive_usd_mn,all_deliver_usd_mn,all_receive_usd_mn,treasury_ex_tips_deliver_usd_mn'));
  assert.equal(lines[0].split(',').length, 1 + Object.keys(D.cols).length);
  assert.equal(lines.find((l) => l.startsWith('2008-10-22')), '2008-10-22,2683588,2627691,57418,49904,80589,91275,22055,20438,2843650,2789308,,,,,,,,');
  assert.ok(lines.find((l) => l.startsWith('1995-01-04')).startsWith('1995-01-04,109361,110427,2363,2077,20472,17327,,,,,'), 'a class not collected is left empty, not zero');
});

test('the daily series: a bar a day and its twenty-day average', () => {
  const c = J.dailyChart(D.daily);
  assert.equal(count(c.svg, /class="dlf-day"/g), D.daily.dates.length);
  assert.equal(c.values.length, D.daily.dates.length);
  assert.equal(c.avg[18], null);
  assert.ok(Math.abs(c.avg[19] - c.values.slice(0, 20).reduce((a, b) => a + b, 0) / 20) < 1e-6);
  assert.equal(J.dailyChart(null), null);
  assert.equal(J.dailyChart({ dates: [], usd: [] }), null);
});

test('colours are measurements: two palette slots for the sides, the status steps for the levels, each with its word', () => {
  assert.deepEqual(J.SIDES.map((s) => s[2]), ['#3987e5', '#d95926']);
  assert.deepEqual(J.LEVELS.map((l) => [l[0], l[1]]), [['normal', 'Normal'], ['elevated', 'Elevated'], ['high', 'High'], ['extreme', 'Extreme']]);
  assert.deepEqual(J.LEVELS.slice(1).map((l) => l[2]), ['#f5c542', '#ee6c2c', '#c81e4a'], 'checked on this surface: neighbours stay apart for full and colour-blind vision');
  for (const [, , ink] of J.LEVELS.slice(1)) assert.ok(PAGE.includes('border-color:' + ink), 'the tile\'s border wears the same ' + ink);
  assert.ok(SRC.split('\n')[0].includes('jh-reskin-skip'));
  assert.ok(plain(J.chip(2)) === 'High' && J.chip(2).includes('#ee6c2c') && plain(J.chip(null)) === 'not measured');
});

test('this view never speaks in the desk\'s own controls: its buttons carry data-dl* only', () => {
  const made = [J.nowHtml(D), J.longChart(D, { cls: 'treasury', range: 'all', log: true }).svg, J.alarmMap(D, 'all').svg, D.episodes.map((e) => J.episodeCard(D, e, 'treasury')).join(''),
    J.crisisTable(D), J.alarmsTable(J.alarmRows(D, 1), { sort: 'from', dir: -1 }, 0), J.weeksTable(D, J.weekRows(D, '2008'), 0)].join('');
  for (const taken of ['data-cls=', 'data-scale=', 'data-sort=', 'data-metric=', 'data-board=', 'data-sym=']) {
    assert.ok(!made.includes(taken), taken + ' belongs to jh-fails-to-deliver.js');
    assert.ok(!SRC.includes(taken), taken + ' is not written by this script');
  }
  assert.ok(made.includes('data-dlzoom="') && made.includes('data-dlopen="') && made.includes('data-dlsort="'));
});

test('the page: both views one click apart, the desk as it was, the dealers sections pinned after it', () => {
  assert.ok(/<button type="button" data-dlview="equity" class="on" aria-pressed="true">/.test(PAGE));
  assert.ok(/<button type="button" data-dlview="dealers" aria-pressed="false">/.test(PAGE));
  assert.deepEqual([...PAGE.matchAll(/<section id="([\w-]+)" data-jh-sec="(\d+)">/g)].map((m) => [m[1], +m[2]]),
    [['s-symbol', 1], ['s-glance', 2], ['s-totals', 3], ['s-boards', 4], ['s-all', 5], ['s-method', 6]]);
  assert.deepEqual([...PAGE.matchAll(/<section id="([\w-]+)" data-jh-sec="(\d+)" data-ftd-view="dealers" hidden>/g)].map((m) => [m[1], +m[2]]),
    [['s-dl-now', 7], ['s-dl-long', 8], ['s-dl-map', 9], ['s-dl-crises', 10], ['s-dl-alarms', 11], ['s-dl-daily', 12], ['s-dl-weeks', 13], ['s-dl-method', 14]]);
  // the sections sit side by side under the page's one numbered parent: a wrapper around a view would itself be
  // numbered, and the desk's own first section would stop being section 1 (live, 2026-12-04: it read 1.1)
  const host = PAGE.slice(PAGE.indexOf('<div class="container" id="ftd-host" data-jh-axis="1">'), PAGE.indexOf('<script src="/jh-fails-to-deliver.js'));
  assert.equal((host.match(/<section /g) || []).length, 26, 'the desk\'s six, the dealers\' eight, the five of the record since 2004 (tests/ftd-history-page.test.js) and the seven pictures (tests/ftd-visuals-page.test.js)');
  assert.ok(!/id="ftd-view-/.test(PAGE) && !/ftd-view-/.test(SRC), 'no wrapper around a view');
  let depth = 0, sectionsAt = new Set();
  for (const m of host.matchAll(/<(\/?)(div|section)\b[^>]*>/g)) {
    if (m[1]) depth -= 1; else { if (m[2] === 'section') sectionsAt.add(depth); depth += 1; }
  }
  assert.deepEqual([...sectionsAt], [1], 'every section is a child of the numbered parent');
  assert.ok(/querySelectorAll\("section\[data-jh-sec\]"\)/.test(SRC) && SRC.includes('get("embed")'));
  assert.ok(PAGE.indexOf('/jh-fails-to-deliver.js?v=') < PAGE.indexOf('/jh-dealer-fails.js?v=') && PAGE.indexOf('/jh-dealer-fails.js?v=') < PAGE.indexOf('JHDealerFails.mount(window'));
  assert.ok(PAGE.includes('dealers.teaser(S.desk.dealers)'), 'the switch says the dealers\' level before the view is opened');
  const ids = [...new Set([...SRC.matchAll(/(?:\$|seg|hover)\("([\w-]+)"/g)].map((m) => m[1]).concat([...SRC.matchAll(/hover\("[\w-]+", "([\w-]+)"/g)].map((m) => m[1])))];
  assert.ok(ids.length >= 30, String(ids.length));
  for (const id of ids) assert.ok(PAGE.includes('id="' + id + '"'), 'the page has #' + id);
  assert.ok(PAGE.includes('<a href="/data/fails-to-deliver/dealers.json">'));
});
