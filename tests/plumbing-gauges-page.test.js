'use strict';
// Khalid, 2026-12-06: "What other data can we add to my system that would detect plumbing stress? Scan my system and add
// all the data that my system dont have that would detect plumbing stress".
// The scan (ops 7255-7258) found two sources the fleet did not hold (the New York Fed's reserve demand elasticity, the
// Federal Reserve's daylight overdrafts) and banked series no engine read (the OFR hedge fund monitor, the Treasury's par
// yields as a curve). justhodl-plumbing-gauges grades thirteen gauges against their own record; jh-plumbing-gauges.js
// draws them on plumbing.html, right under the composite. The fixture is the engine's own document from its dry run
// on the runner (ops 7259).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const J = require(path.join(R, 'jh-plumbing-gauges.js'));
const D = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'plumbing-gauges.json.gz'))).toString('utf8')).document;
const PAGE = fs.readFileSync(path.join(R, 'plumbing.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-plumbing-gauges.js'), 'utf8');
const G = (id) => J.gaugeOf(D, id);
const count = (text, re) => (text.match(re) || []).length;
const plain = (html) => html.replace(/<svg[\s\S]*?<\/svg>/g, ' ').replace(/<[^>]+>/g, ' ').replace(/&#39;/g, "'").replace(/\s+/g, ' ').trim();
const IDS = ['rde', 'dlod_peak', 'dlod_avg', 'curve_fit', 'basis_short', 'basis_unwind', 'hf_leverage', 'hf_repo', 'hf_overnight', 'rv_leverage', 'repo_top10', 'scoos_terms', 'scoos_leverage'];

test('the document: thirteen gauges in four groups, each a whole record with a grade for every reading', () => {
  assert.deepEqual([D.contract, D.engine, D.version, D.n, D.left_out, D.inputs_missing], ['plumbing-gauges.v1', 'justhodl-plumbing-gauges', '1.0.0', 13, [], []]);
  assert.deepEqual(D.gauges.map((g) => g.id), IDS);
  assert.deepEqual(D.groups.map((g) => [g.id, g.gauges.length]), [['reserves', 3], ['treasury', 3], ['funds', 5], ['dealers', 2]]);
  for (const g of D.gauges) {
    assert.deepEqual([g.dates.length, g.values.length, g.grade.length], [g.n, g.n, g.n], g.id);
    for (let i = 1; i < g.n; i++) assert.ok(g.dates[i] > g.dates[i - 1], g.id + ' ' + g.dates[i]);
    assert.ok(g.what && g.how && g.publisher && /^https:\/\//.test(g.url) && g.published, g.id);
    assert.equal(g.now.level, J.LEVELS[g.grade[g.n - 1]][0], g.id);
    assert.equal(g.now.late, false, g.id);
  }
  assert.deepEqual([G('rde').first, G('dlod_peak').first, G('curve_fit').first, G('basis_short').first, G('hf_leverage').first, G('scoos_terms').first],
    ['2010-01-20', '1994-04-27', '1996-01-02', '2013-03-05', '2013-03-31', '2011-09-30']);
  assert.deepEqual(D.headline.counts, { normal: 8, elevated: 3, high: 2, extreme: 0 });
  assert.deepEqual(D.headline.above_normal.map((a) => [a.id, a.level]), [['dlod_peak', 'high'], ['hf_leverage', 'high'], ['rde', 'elevated'], ['curve_fit', 'elevated'], ['hf_repo', 'elevated']]);
  assert.equal(D.calls_eligible || D.execution_eligible, false);
});

test('what the record holds: the figures a reader will check first', () => {
  const rde = G('rde'), i = rde.dates.indexOf('2019-09-16');
  assert.deepEqual([rde.values[i], rde.bands.p97_5[i] < 0, rde.grade[i], rde.now.value, rde.now.level], [-1.34, true, 3, -0.3268, 'elevated']);
  assert.deepEqual(G('dlod_peak').record, { value: 275.563, date: '2008-10-08' });
  assert.deepEqual([G('dlod_peak').episodes.lehman2008.level, G('curve_fit').episodes.lehman2008.level, G('basis_unwind').episodes.mar2020.value, G('scoos_terms').record.value],
    ['high', 'extreme', -17.377, 78.26]);
  assert.deepEqual([G('basis_short').now.date, G('basis_short').now.value, G('hf_leverage').now.value, G('hf_repo').now.value], ['2026-11-17', 969.58, 2.5155, 61.37]);
});

test('figures are written in the gauge\'s own unit', () => {
  assert.deepEqual([J.fmt(9.406, G('dlod_peak')), J.fmt(10.34, G('curve_fit')), J.fmt(969.58, G('basis_short')), J.fmt(2.5155, G('hf_leverage')), J.fmt(61.37, G('hf_repo'))],
    ['$9.41bn', '10.3 bp', '$970bn', '2.52×', '61%']);
  assert.deepEqual([J.fmt(-0.3268, G('rde')), J.fmt(5.88, G('scoos_terms')), J.fmt(-65.22, G('scoos_leverage')), J.fmt(6.643, G('basis_unwind'), true), J.fmt(-17.377, G('basis_unwind'), true)],
    ['−0.33', '+6%', '−65%', '+6.6%', '−17.4%']);
  assert.deepEqual([J.fmt(null, G('rde')), J.fmt(1234.5, { unit: '$bn', places: 0 }), J.day('2008-10-08'), J.day('')], ['–', '$1,235bn', 'Oct 8, 2008', '–']);
});

test('ranges, axis steps and alarm runs', () => {
  const c = G('curve_fit');
  assert.deepEqual(J.rangeOf(c, 'all'), [0, c.n - 1]);
  const five = J.rangeOf(c, '5y');
  assert.ok(c.dates[five[0]] >= '2021-12-03' && c.dates[five[0] - 1] < '2021-12-03' && five[1] === c.n - 1);
  assert.deepEqual(J.nice(0, 31.7).ticks, [0, 10, 20, 30, 40]);
  assert.deepEqual(J.nice(-5.66, 5.2).ticks, [-6, -4, -2, 0, 2, 4, 6]);
  assert.deepEqual(J.levelRuns([0, 1, 1, 2, 0, 0, 3, 3, 1], 0, 8), [[1, 2, 1], [3, 3, 2], [6, 7, 3], [8, 8, 1]]);
  assert.deepEqual(J.levelRuns([0, 1, 1, 2, 0, 0, 3, 3, 1], 2, 6), [[2, 2, 1], [3, 3, 2], [6, 6, 3]]);
});

test('the chart of a gauge: its line, the named stretches inside its record, its alarm strip', () => {
  const curve = J.chart(D, G('curve_fit'), { range: 'all' }).svg;
  assert.equal(count(curve, /class="pg-band"/g), 14);
  assert.equal(count(curve, /class="pg-line"/g), 1);
  assert.equal(count(curve, /class="pg-level"/g), 1);
  assert.equal(count(curve, /class="pg-normal"/g), 1);
  assert.equal(count(curve, /class="pg-alarm"/g), J.levelRuns(G('curve_fit').grade, 0, G('curve_fit').n - 1).length);
  assert.match(curve, />Lehman<\/text>/);
  assert.match(curve, />30 bp<\/text>/);
  const rde = J.chart(D, G('rde'), { range: 'all' }).svg;
  assert.equal(count(rde, /class="pg-bandfill"/g), 2);                      // the New York Fed's two bands
  assert.equal(count(rde, /class="pg-band"/g), 8);                         // its record starts in 2010: eight named stretches fall inside it
  assert.equal(count(rde, /class="pg-level"/g), 0);
  assert.match(rde, /stroke-dasharray="3 3"/);                             // the zero line
  const two = J.chart(D, G('basis_short'), { range: '2y' });
  assert.deepEqual([two.geo.i1, G('basis_short').dates[two.geo.i0] >= '2024-11-17'], [G('basis_short').n - 1, true]);
  assert.equal(count(two.svg, /class="pg-band"/g), 1);                     // only April 2025 falls in the last two years
});

test('one reading in words', () => {
  const rde = G('rde'), peak = G('dlod_peak');
  assert.equal(plain(J.readOne(rde, rde.dates.indexOf('2019-09-16'))),
    'Sep 16, 2019 · reserve scarcity −1.34 · two thirds of estimates −1.72 to −0.94 · nineteen twentieths −2.05 to −0.48 Extreme');
  assert.equal(plain(J.readOne(peak, peak.n - 1)),
    'Sep 30, 2026 · intraday overdrafts, peak $9.41bn · 1.53× normal ($6.15bn) · above 80% of the five years before High');
  assert.equal(plain(J.readOne(G('hf_leverage'), G('hf_leverage').n - 1)), 'Jun 30, 2026 · hedge-fund leverage 2.52× · above 90% of its record to then High');
  assert.equal(J.readOne(rde, -1), '');
});

test('a tile carries the gauge\'s figure, its move, its level and where it stands', () => {
  const t = J.tile(G('dlod_peak'), true);
  assert.match(t, /data-pg-gauge="dlod_peak" data-level="high" aria-pressed="true"/);
  assert.equal(plain(t), 'Intraday overdrafts, peak High $9.41bn ▲ $4.83bn since Sep 16 1.53× normal · Sep 30, 2026');
  assert.equal(plain(J.tile(G('rde'), false)), 'Reserve scarcity Elevated −0.33 ▲ 0.05 since Nov 6 two thirds of estimates −0.54 to −0.11 · Nov 16, 2026');
  assert.equal(plain(J.tile(G('scoos_leverage'), false)), 'Funds cutting leverage Normal 0% unchanged above 32% of its record (lower is strain) · Sep 30, 2026');
  assert.match(J.tile(G('rde'), false), /aria-pressed="false"/);
  assert.equal(count(J.tile(G('curve_fit'), false), /<svg class="pg-spark"/g), 1);
});

test('the status line names every gauge above its normal and opens it', () => {
  const s = J.statusHtml(D);
  assert.equal(plain(s), '5 of 13 gauges stand above their normal: Intraday overdrafts, peak High , Hedge-fund leverage High , Reserve scarcity Elevated , Curve dislocation Elevated , Hedge-fund repo borrowing Elevated . 8 normal. Built 2026-12-06 18:29 UTC.');
  assert.deepEqual((s.match(/data-pg-gauge="([a-z_0-9]+)"/g) || []).map((m) => m.slice(15, -1)), ['dlod_peak', 'hf_leverage', 'rde', 'curve_fit', 'hf_repo']);
  assert.equal(J.firstOpen(D), 'dlod_peak');
  const calm = JSON.parse(JSON.stringify({ n: 13, headline: { above_normal: [], counts: { normal: 13 }, late: ['basis_short'] }, generated_at: D.generated_at, gauges: [{ id: 'rde' }] }));
  assert.match(plain(J.statusHtml(calm)), /^All 13 gauges stand at their normal\. 13 normal\. 1 read an input older than its publisher’s rhythm allows\./);
  assert.equal(J.firstOpen(calm), 'rde');
});

test('each named stress and every stretch above normal open whole', () => {
  const peak = G('dlod_peak'), ep = J.episodesTable(D, peak);
  assert.equal(count(ep, /<tr><td class="l">/g), 14);
  assert.match(plain(ep), /Lehman and the money-fund run \$275\.56bn Oct 8, 2008 High/);
  assert.match(plain(ep), /^Named stretch Furthest On Level April 2025 tariff shock/);          // newest first
  assert.equal(count(J.episodesTable(D, G('hf_repo')), /<tr><td class="l">/g), 7);
  const some = J.alarmsTable(peak, false), all = J.alarmsTable(peak, true);
  assert.deepEqual([count(some, /<tr><td class="l">/g), count(all, /<tr><td class="l">/g), peak.alarms.length], [8, 32, 32]);
  assert.match(some, /data-pg-all="1">Show all 32 stretches/);
  assert.doesNotMatch(all, /data-pg-all/);
  assert.match(plain(J.alarmsTable(G('hf_overnight'), false)), /No stretch above normal/);
});

test('the whole block: four groups, thirteen tiles, one gauge open with its chart, the notes', () => {
  const html = J.render(D, { open: 'rde', range: 'all', all: false });
  assert.deepEqual([count(html, /class="pg-group"/g), count(html, /class="pg-tile"/g), count(html, /class="pg-detail"/g), count(html, /<svg class="pg-chart"/g)], [4, 13, 1, 1]);
  assert.deepEqual((html.match(/class="pg-tile" data-pg-gauge="([a-z_0-9]+)"/g) || []).map((m) => m.split('"')[3]), IDS);
  assert.match(html, /data-pg-detail="rde"/);
  assert.equal(count(html, /aria-pressed="true"/g), 2);                    // the open gauge's tile and the range in use
  assert.match(plain(html), /What it is\. How far the federal funds rate moves when reserves change/);
  assert.match(plain(html), /source: Federal Reserve Bank of New York \. \(c\) Federal Reserve Bank of New York\. Content from the New York Fed subject to the Terms of Use at newyorkfed\.org\./);
  assert.equal(count(html, /<li>/g), D.notes.length);
  assert.match(plain(J.render(D, { open: 'nothing', range: 'all', all: false })), /Reserve demand elasticity/);   // an unknown gauge opens the first
});

test('the page carries the block right under the composite, and the script before the page kits', () => {
  const at = (needle) => { const i = PAGE.indexOf(needle); assert.ok(i >= 0, needle); return i; };
  const block = at('<section id="plumbing-gauges" data-plumbing-gauges');
  assert.ok(at('<div id="composite"') < block && block < at('<div class="layers">'));
  assert.equal(count(PAGE, /data-plumbing-gauges/g), 1);
  const script = at('<script src="/jh-plumbing-gauges.js?v=');
  assert.ok(at('/jh-eurodollar-research.js') < script && script < at('<script src="/jh-glance.js'));
  assert.match(PAGE, /<script src="\/jh-glance\.js\?v=[0-9a-z]+" defer><\/script>\n<div data-jed="plumbing"><\/div>\n<script src="\/jh-engine-data\.js/);   // the kits' mounts untouched
  assert.match(PAGE, /<div data-glance="plumbing"><\/div>/);
});

test('no address moves: the page keeps its section axis, and the block has a number of its own', () => {
  // Adding a big block inside .container gave it more big children than the body, so the numbering took the container
  // as the page's axis and every section changed its number (seen live by ops 7261). The axis is pinned where it was.
  assert.match(PAGE, /<body data-jh-axis>/);
  const reg = JSON.parse(fs.readFileSync(path.join(R, 'config', 'section-registry.json'), 'utf8')).pages.plumbing.sections;
  const top = Object.fromEntries(reg.map((s) => [s.key, s.n]));
  assert.deepEqual([top['plumbing-stress'], top['eurodollar-context'], top['engine-data']], ['1', '7', '22']);
  const subs = Object.fromEntries(reg.find((s) => s.key === 'plumbing-stress').sub.map((x) => [x.key, [x.n, x.id]]));
  assert.deepEqual([subs['plumbing-stress/composite'], subs['plumbing-stress/conceptmap'], subs['plumbing-stress/alertshost'], subs['plumbing-stress/plumbing-gauges']],
    [['1.1', 'composite'], ['1.3', 'conceptMap'], ['1.4', 'alertsHost'], ['1.11', 'plumbing-gauges']]);
  const all = reg.flatMap((s) => [s.n].concat(s.sub.map((x) => x.n)));
  assert.equal(new Set(all).size, all.length);
});

test('the script: one document, no provider, no at-sign, exported for tests', () => {
  assert.equal(J.KEY, 'data/plumbing-gauges.json');
  assert.equal(SRC.indexOf(String.fromCharCode(64)), -1);
  assert.match(SRC.split('\n')[0], /jh-reskin-skip/);
  assert.doesNotMatch(SRC, /https?:\/\/(?!www\.w3\.org)/);
  assert.deepEqual(J.LEVELS.map((l) => l[0]), D.levels);
  assert.deepEqual(J.RANGES.map((r) => r[0]), ['all', '10y', '5y', '2y']);
});
