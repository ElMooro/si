'use strict';
// Khalid, 2026-12-06: "What other data can we add to my system that would detect plumbing stress? Scan my system and add
// all the data that my system dont have that would detect plumbing stress".
// Then: "now put  a chart for every single metric at the top of the page dating back as far as that metric goes and also
// put a chart that combines all of them and improve the visual that sum up all of them. also i think you should add DXY,
// and ice bank of america semi worst from fred , also btp bund", and "also add united states repo rate, overnight spike
// signal stress and 4 week treasury secondary market a huge spide signal stress , german 10 year minus italian 10 year,
// Claims on euro-area residents in foreign currency".
// justhodl-plumbing-gauges 1.1.0 grades twenty-three gauges against their own record and carries a month-by-month view
// of all of them; jh-plumbing-gauges.js draws, at the top of plumbing.html: what stands above normal today, a chart of
// every gauge over its whole record, all gauges together, and one gauge in full. The fixture is the engine's own
// document from its dry run on the runner (ops 7266).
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
const IDS = ['rde', 'dlod_peak', 'dlod_avg', 'repo_spike', 'bill4w', 'curve_fit', 'basis_short', 'basis_unwind', 'dxy', 'ig_ytw', 'hy_ytw', 'ccc_ytw', 'eurohy_ytw', 'em_ytw', 'btp_bund', 'fx_claims',
  'hf_leverage', 'hf_repo', 'hf_overnight', 'rv_leverage', 'repo_top10', 'scoos_terms', 'scoos_leverage'];        // in the order the page draws them: group by group
const STATE = { open: 'rde', range: 'all', all: false, mix: 'count', heat: 'level' };
const C = D.combined, AT = (m) => C.months.indexOf(m);

test('the document: twenty-three gauges in six groups, each a whole record with a grade for every reading', () => {
  assert.deepEqual([D.contract, D.engine, D.version, D.n, D.left_out, D.inputs_missing], ['plumbing-gauges.v2', 'justhodl-plumbing-gauges', '1.1.0', 23, [], []]);
  assert.deepEqual(D.groups.flatMap((g) => g.gauges), IDS);
  assert.deepEqual(D.groups.map((g) => [g.id, g.gauges.length]), [['reserves', 3], ['money', 2], ['treasury', 3], ['markets', 8], ['funds', 5], ['dealers', 2]]);
  for (const g of D.gauges) {
    assert.deepEqual([g.dates.length, g.values.length, g.grade.length], [g.n, g.n, g.n], g.id);
    for (let i = 1; i < g.n; i++) assert.ok(g.dates[i] > g.dates[i - 1], g.id + ' ' + g.dates[i]);
    assert.ok(g.what && g.how && g.publisher && /^https:\/\//.test(g.url) && g.published && g.mode, g.id);
    assert.equal(g.now.level, J.LEVELS[g.grade[g.n - 1]][0], g.id);
    assert.equal(g.now.late, false, g.id);
    assert.equal(g.x, undefined, g.id);                                    // times normal is the smoothed line over its normal: not stored twice
  }
  assert.deepEqual(Object.fromEntries(D.gauges.map((g) => [g.id, g.first.slice(0, 7)])), { rde: '2010-01', dlod_peak: '1994-04', dlod_avg: '1994-04', curve_fit: '1996-01', basis_short: '2013-03',
    basis_unwind: '2013-04', repo_spike: '1998-02', bill4w: '2001-07', dxy: '1999-01', ig_ytw: '1996-12', hy_ytw: '1996-12', ccc_ytw: '1996-12', eurohy_ytw: '1997-12', em_ytw: '1998-12', btp_bund: '1991-03',
    fx_claims: '1999-01', hf_leverage: '2013-03', hf_repo: '2013-03', hf_overnight: '2013-03', rv_leverage: '2013-03', repo_top10: '2013-03', scoos_terms: '2011-09', scoos_leverage: '2011-09' });
  assert.deepEqual(D.headline.counts, { normal: 14, elevated: 7, high: 2, extreme: 0 });
  assert.deepEqual(D.headline.above_normal.map((a) => [a.id, a.level]), [['dlod_peak', 'high'], ['hf_leverage', 'high'], ['rde', 'elevated'], ['curve_fit', 'elevated'], ['bill4w', 'elevated'],
    ['dxy', 'elevated'], ['ig_ytw', 'elevated'], ['ccc_ytw', 'elevated'], ['hf_repo', 'elevated']]);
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

test('the ten gauges he asked for: the dollar, yields to worst, BTP-Bund, the repo rate, the four-week bill, the Eurosystem\'s claims', () => {
  const repo = G('repo_spike'), bill = G('bill4w'), dxy = G('dxy'), btp = G('btp_bund'), claims = G('fx_claims');
  assert.deepEqual([repo.record, repo.episodes.repo2019.level, repo.episodes.mar2020.level, repo.now.value, repo.now.level, repo.signed],
    [{ value: 312.5, date: '2019-09-17' }, 'extreme', 'high', 5.5, 'normal', true]);
  assert.deepEqual([bill.stress, bill.mode, bill.record, bill.episodes.lehman2008.level, bill.now.value, bill.now.level], ['either', 'either', { value: -290, date: '2007-08-20' }, 'extreme', 23.5, 'elevated']);
  assert.deepEqual([dxy.mode, dxy.pace_over, dxy.now.value, dxy.now.pace, dxy.now.level, dxy.episodes.lehman2008.level, dxy.pace.length], ['pace', 'thirteen weeks', 104.427, 5.58, 'elevated', 'extreme', dxy.n]);
  assert.deepEqual(['ig_ytw', 'hy_ytw', 'ccc_ytw', 'eurohy_ytw', 'em_ytw'].map((k) => [G(k).now.value, G(k).now.level, G(k).record.date.slice(0, 7)]),
    [[6, 'elevated', '2008-10'], [8.58, 'normal', '2008-12'], [18.31, 'elevated', '2008-12'], [6.74, 'normal', '2008-12'], [6.73, 'normal', '2008-10']]);
  assert.deepEqual([btp.last, btp.now.value, btp.now.level, btp.record, btp.episodes.aug2011.level], ['2026-12-04', 94.4, 'normal', { value: 727, date: '1992-10-15' }, 'extreme']);
  assert.match(btp.attribution, /banked daily spread to 2026-10-01; from then on Italy's ten-year yield less the Bundesbank's Bund yield/);
  assert.match(btp.name, /German less Italian, sign turned/);              // "german 10 year minus italian 10 year" is this gauge read the other way up
  assert.deepEqual([claims.record, claims.episodes.lehman2008.level, claims.episodes.mar2020.level, claims.now.value, claims.now.level],
    [{ value: 248.854, date: '2008-12-05' }, 'extreme', 'extreme', 19.843, 'normal']);
});

test('figures are written in the gauge\'s own unit', () => {
  assert.deepEqual([J.fmt(9.406, G('dlod_peak')), J.fmt(10.34, G('curve_fit')), J.fmt(969.58, G('basis_short')), J.fmt(2.5155, G('hf_leverage')), J.fmt(61.37, G('hf_repo'))],
    ['$9.41bn', '10.3 bp', '$970bn', '2.52×', '61%']);
  assert.deepEqual([J.fmt(-0.3268, G('rde')), J.fmt(5.88, G('scoos_terms')), J.fmt(-65.22, G('scoos_leverage')), J.fmt(6.643, G('basis_unwind'), true), J.fmt(-17.377, G('basis_unwind'), true)],
    ['−0.33', '+6%', '−65%', '+6.6%', '−17.4%']);
  assert.deepEqual([J.fmt(null, G('rde')), J.fmt(1234.5, { unit: '$bn', places: 0 }), J.day('2008-10-08'), J.day('')], ['–', '$1,235bn', 'Oct 8, 2008', '–']);
  assert.deepEqual([J.fmt(19.843, G('fx_claims')), J.fmt(23.5, G('bill4w'), true), J.fmt(-290, G('bill4w'), true), J.fmt(104.427, G('dxy')), J.fmt(94.4, G('btp_bund')), J.fmt(8.58, G('hy_ytw'))],
    ['€19.8bn', '+23.5 bp', '−290.0 bp', '104.43', '94 bp', '8.58%']);
  assert.deepEqual([J.monthName('2008-10'), J.monthName('1991-03'), J.monthName('')], ['Oct 2008', 'Mar 1991', '–']);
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
  assert.deepEqual(J.runsOf('--0011130'), [[0, 1, '-'], [2, 3, '0'], [4, 6, '1'], [7, 7, '3'], [8, 8, '0']]);
});

test('a long record is thinned for a small chart without losing its spikes', () => {
  assert.deepEqual(J.thin([1, 5, 2, 9, 3, 0, 4, 4, 8, 7, 6, 1], 0, 11, 3), [[0, 1], [3, 9], [5, 0], [6, 4], [8, 8], [11, 1]]);   // each column keeps its lowest and highest, in the order they came
  assert.deepEqual(J.thin([1, null, 3], 0, 2, 176), [[0, 1], [2, 3]]);
  const repo = G('repo_spike'), pts = J.thin(repo.values, 0, repo.n - 1, 176);
  assert.ok(pts.length <= 353 && repo.n > 7000);
  assert.equal(Math.max(...pts.map((p) => p[1])), 312.5);                  // the one day of 17 September 2019 is still there
  assert.equal(pts[pts.length - 1][0], repo.n - 1);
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
  assert.equal(plain(J.readOne(peak, peak.n - 1)), 'Sep 30, 2026 · intraday overdrafts, peak $9.41bn · 1.53× normal ($6.15bn) High');
  assert.equal(J.timesNormal(peak, peak.n - 1).toFixed(2), peak.now.x.toFixed(2));                                     // the page's quotient is the engine's
  assert.equal(plain(J.readOne(G('dxy'), G('dxy').n - 1)), 'Nov 23, 2026 · dollar index (dxy) 104.43 · +5.6% in thirteen weeks Elevated');
  assert.equal(plain(J.readOne(G('bill4w'), G('bill4w').dates.indexOf('2008-09-17'))), 'Sep 17, 2008 · 4-week bill spike −193.0 bp Extreme');
  assert.equal(plain(J.readOne(G('repo_spike'), G('repo_spike').dates.indexOf('2019-09-17'))), 'Sep 17, 2019 · us repo rate spike +312.5 bp Extreme');
  assert.equal(plain(J.readOne(G('fx_claims'), G('fx_claims').dates.indexOf('2008-12-05'))), 'Dec 5, 2008 · eurosystem fx claims €248.9bn · 4.55× normal (€54.7bn) Extreme');
  assert.equal(plain(J.readOne(G('hy_ytw'), G('hy_ytw').dates.indexOf('2008-12-12'))), 'Dec 12, 2008 · high-yield yield to worst 22.66% · smoothed 22.33% · 2.06× normal (10.82%) High');
  assert.equal(plain(J.readOne(G('hf_leverage'), G('hf_leverage').n - 1)), 'Jun 30, 2026 · hedge-fund leverage 2.52× · above 90% of its record to then High');
  assert.equal(J.readOne(rde, -1), '');
});

test('a card carries the gauge\'s figure, its move, its level, where it stands, and its whole record as a chart', () => {
  const t = J.tile(D, G('dlod_peak'), true);
  assert.match(t, /data-pg-gauge="dlod_peak" data-level="high" aria-pressed="true"/);
  assert.equal(plain(t), 'Reserves and payments Intraday overdrafts, peak High $9.41bn ▲ $4.83bn since Sep 16 1.53× normal · Sep 30, 2026');
  assert.equal(plain(J.tile(D, G('rde'), false)), 'Reserves and payments Reserve scarcity Elevated −0.33 ▲ 0.05 since Nov 6 two thirds of estimates −0.54 to −0.11 · Nov 16, 2026');
  assert.equal(plain(J.tile(D, G('scoos_leverage'), false)), "Dealers' terms Funds cutting leverage Normal 0% unchanged above 32% of its record (lower is strain) · Sep 30, 2026");
  assert.equal(plain(J.tile(D, G('dxy'), false)), 'Dollar, credit and Europe Dollar index (DXY) Elevated 104.43 ▲ 0.68 since Nov 20 +5.6% in thirteen weeks · Nov 23, 2026');
  assert.equal(plain(J.tile(D, G('bill4w'), false)), 'Money-market rates 4-week bill spike Elevated +23.5 bp ▼ 2.0 bp since Dec 2 further from zero than 83% of its record (either way is strain) · Dec 3, 2026');
  assert.equal(plain(J.tile(D, G('fx_claims'), false)), 'Dollar, credit and Europe Eurosystem FX claims Normal €19.8bn ▼ €0.6bn since Nov 20 1.03× normal · Nov 27, 2026');
  assert.match(J.tile(D, G('rde'), false), /aria-pressed="false"/);
  assert.equal(count(J.tile(D, G('curve_fit'), false), /<svg class="pg-mini" data-pg-mini="curve_fit"/g), 1);
});

test('the chart on a card: the whole record from its first reading, named stresses shaded, the alarm strip, both ends labelled', () => {
  const repo = G('repo_spike'), m = J.mini(D, repo), words = (m.match(/<text[^>]*>[^<]*<\/text>/g) || []).map((x) => x.replace(/<[^>]+>/g, ''));
  assert.deepEqual([count(m, /class="pg-mline"/g), count(m, /class="pg-mband"/g), count(m, /class="pg-mdot"/g), count(m, /class="pg-mcross"/g)], [1, 14, 1, 1]);
  assert.equal(count(m, /class="pg-malarm"/g), J.levelRuns(repo.grade, 0, repo.n - 1).length);
  assert.deepEqual(words, ['Feb 1998', '2026', '2010', '2020', '+312.5 bp', '−309.0 bp']);          // first reading, newest year, years between, the highest and lowest reading
  assert.match(m, /aria-label="US repo rate spike, Feb 20, 1998 to Dec 3, 2026"/);
  const funds = J.mini(D, G('hf_leverage'));
  assert.equal(count(funds, /class="pg-mband"/g), 7);                       // its record starts in 2013: seven named stretches fall inside it
  assert.match(funds, />Mar 2013<\/text>/);
  assert.match(J.mini(D, G('dlod_peak')), /class="pg-mdot"[^>]*fill="#ee6c2c"/);                     // the newest reading wears its level
  for (const g of D.gauges) assert.ok(J.mini(D, g).length < 40000, g.id);   // twenty-three of them are drawn at once
  assert.equal(plain(J.miniRead(repo, repo.dates.indexOf('2019-09-17'))), 'Sep 17, 2019 · +312.5 bp Extreme');
  assert.equal(plain(J.miniRead(G('dlod_peak'), G('dlod_peak').dates.indexOf('2008-10-08'))), 'Oct 8, 2008 · $275.56bn · smoothed, 1.36× normal High');
});

test('the status line names every gauge above its normal and opens it', () => {
  const s = J.statusHtml(D);
  assert.equal(plain(s), '9 of 23 gauges stand above their normal: Intraday overdrafts, peak High , Hedge-fund leverage High , Reserve scarcity Elevated , Curve dislocation Elevated , 4-week bill spike Elevated , ' +
    'Dollar index (DXY) Elevated , IG yield to worst Elevated , CCC yield to worst Elevated , Hedge-fund repo borrowing Elevated . 14 normal. Built 2026-12-06 19:59 UTC.');
  assert.deepEqual((s.match(/data-pg-gauge="([a-z_0-9]+)"/g) || []).map((m) => m.slice(15, -1)), ['dlod_peak', 'hf_leverage', 'rde', 'curve_fit', 'bill4w', 'dxy', 'ig_ytw', 'ccc_ytw', 'hf_repo']);
  assert.equal(J.firstOpen(D), 'dlod_peak');
  const calm = JSON.parse(JSON.stringify({ n: 13, headline: { above_normal: [], counts: { normal: 13 }, late: ['basis_short'] }, generated_at: D.generated_at, gauges: [{ id: 'rde' }] }));
  assert.match(plain(J.statusHtml(calm)), /^All 13 gauges stand at their normal\. 13 normal\. 1 read an input older than its publisher’s rhythm allows\./);
  assert.equal(J.firstOpen(calm), 'rde');
});

test('today at a glance: four counts and one cell for each gauge, the most strained first', () => {
  const b = J.levelBar(D);
  assert.equal(plain(b), '0 Extreme 2 High 7 Elevated 14 Normal one cell for each of the 23 gauges, the most strained first · point at one for its name, click to open it All gauges together ↓');
  assert.deepEqual((b.match(/class="pg-stat" data-level="([a-z]+)" data-zero="(true|false)"/g) || []).map((m) => m.split('"')[3] + ':' + m.split('"')[5]), ['extreme:true', 'high:false', 'elevated:false', 'normal:false']);
  const cells = (b.match(/class="pg-cell" data-pg-gauge="[a-z_0-9]+" data-level="[a-z]+"/g) || []).map((m) => [m.split('"')[3], m.split('"')[5]]);
  assert.equal(cells.length, 23);
  assert.deepEqual(cells.slice(0, 3), [['dlod_peak', 'high'], ['hf_leverage', 'high'], ['rde', 'elevated']]);
  assert.deepEqual(cells.map((c) => c[1]).join(' ').replace(/(\w+)( \1)*/g, (m, w) => w + m.split(' ').length), 'high2 elevated7 normal14');
  assert.match(b, /title="Intraday overdrafts, peak: High, \$9\.41bn" aria-label="Intraday overdrafts, peak: High, \$9\.41bn"/);   // a cell is never colour alone
  assert.match(b, /data-pg-jump="mix"/);
});

test('all gauges together: month by month since 1991, how many stood above normal and each gauge\'s own row', () => {
  assert.deepEqual([C.months[0], C.months[C.months.length - 1], C.months.length, Object.keys(C.grade).length], ['1991-03', '2026-12', 430, 23]);
  const at = (m) => [C.have[AT(m)], C.elevated[AT(m)], C.high[AT(m)], C.extreme[AT(m)]];
  assert.deepEqual([at('1991-03'), at('2008-10'), at('2019-09'), at('2020-03'), at('2026-12')], [[1, 0, 0, 0], [13, 1, 5, 6], [23, 3, 3, 2], [23, 3, 10, 2], [23, 7, 2, 0]]);
  const now = C.months.length - 1;
  assert.deepEqual([C.elevated[now], C.high[now], C.extreme[now]], [D.headline.counts.elevated, D.headline.counts.high, D.headline.counts.extreme]);   // the newest month says what the top line says
  const m = J.mix(D, STATE);
  assert.match(plain(m), /^All gauges together how many of the gauges stood above their normal in each month since Mar 1991, and every gauge’s own row under the same months\./);
  assert.deepEqual([count(m, /class="pg-mixband"/g), count(m, /class="pg-mixhave"/g), count(m, /class="pg-mrow pg-hrow"/g), count(m, /class="pg-hg"/g), count(m, /class="pg-mixfew"/g)], [14, 1, 23, 6, 0]);
  let bars = 0;
  for (let i = 0; i < C.months.length; i++) for (const k of ['elevated', 'high', 'extreme']) if (C[k][i]) bars++;
  assert.equal(count(m, /class="pg-mixbar"/g), bars);
  assert.deepEqual((m.match(/class="pg-hl" data-pg-gauge="([a-z_0-9]+)"/g) || []).map((x) => x.split('"')[3]), IDS);
  assert.equal(count(m, /class="pg-hl" data-pg-gauge="rde" aria-pressed="true"/g), 1);
  assert.match(m, /data-pg-mixmode="count" aria-pressed="true"/);
  assert.match(m, /data-pg-heat="level" aria-pressed="true"/);
  const row = m.slice(m.indexOf('data-pg-row="repo_spike"'), m.indexOf('data-pg-row="bill4w"'));
  assert.equal(count(row, /fill="#c81e4a"/g), 1);                          // one extreme month in the repo rate's row: September 2019
  assert.equal(count(row, /<rect /g), J.runsOf(C.grade.repo_spike).filter((r) => r[2] !== '-').length);
  assert.equal(plain(J.mixRead(D, AT('2008-10'))), 'Oct 2008 · 12 of 13 gauges with a record above normal · Extreme 4-week bill spike, Dollar index (DXY), Euro high-yield yield, EM corporate yield, BTP-Bund spread, ' +
    'Eurosystem FX claims · High Intraday overdrafts, peak, Curve dislocation, IG yield to worst, High-yield yield to worst, CCC yield to worst · Elevated Intraday overdrafts, average · Lehman and the money-fund run');
  assert.equal(plain(J.mixRead(D, AT('2019-09'))), 'Sep 2019 · 8 of 23 gauges with a record above normal · Extreme Reserve scarcity, US repo rate spike · High Intraday overdrafts, peak, Hedge-fund leverage, ' +
    'Hedge-fund repo borrowing · Elevated Intraday overdrafts, average, Basis-trade size, Relative-value leverage · September 2019 repo spike');
  assert.match(plain(J.mixRead(D, AT('1995-06'))), /^Jun 1995 · 0 of 3 gauges with a record above normal$/);
});

test('the combined chart\'s other views: the share of gauges, and each gauge\'s place in its own record', () => {
  const share = J.mix(D, Object.assign({}, STATE, { mix: 'share' }));
  assert.match(plain(share), /the share of the gauges stood above their normal .* Before Dec 1996 fewer than 5 gauges had a record, so no share is drawn\./);
  assert.deepEqual([count(share, /class="pg-mixfew"/g), count(share, /class="pg-mixhave"/g)], [1, 0]);
  assert.match(share, /data-pg-mixmode="share" aria-pressed="true"/);
  assert.match(share, /<span style="bottom:100\.00%">100%<\/span>/);
  assert.equal(count(share, /class="pg-mixbar"[^>]* x="(\d+)\.06"/g) > 500, true);
  const first = +(share.match(/class="pg-mixbar" data-level="[a-z]+" x="(\d+)\.06"/) || [])[1];
  assert.ok(first >= AT('1996-12'));                                       // nothing is drawn before five gauges had a record
  const rank = J.mix(D, Object.assign({}, STATE, { heat: 'rank' }));
  assert.match(rank, /data-pg-heat="rank" aria-pressed="true"/);
  assert.match(plain(rank), /lowest tenth of its own record highest tenth where lower is strain the scale is turned, so bright is always the strained end/);
  assert.equal(count(rank, /class="pg-mrow pg-hrow"/g), 23);
  assert.ok(count(rank, /fill="rgb\(150,200,255\)"/g) > 20);               // the top tenth of a record is the brightest step
  assert.doesNotMatch(rank.slice(rank.indexOf('pg-hrow')), /fill="#c81e4a"/);
  assert.equal(J.mix({ gauges: D.gauges, groups: D.groups, n: D.n }, STATE), '');                    // a document without the combined view draws no chart of it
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

test('the whole block: today, twenty-three charts, all gauges together, one gauge in full, the notes - in that order', () => {
  const html = J.render(D, STATE);
  assert.deepEqual([count(html, /class="pg-stat"/g), count(html, /class="pg-cell"/g), count(html, /class="pg-tile"/g), count(html, /<svg class="pg-mini"/g), count(html, /<svg class="pg-mtop"/g),
    count(html, /class="pg-detail"/g), count(html, /<svg class="pg-chart"/g)], [4, 23, 23, 23, 1, 1, 1]);
  assert.deepEqual((html.match(/class="pg-tile" data-pg-gauge="([a-z_0-9]+)"/g) || []).map((m) => m.split('"')[3]), IDS);
  const order = ['<h2 class="pg-title">More plumbing gauges</h2>', 'data-pg-status="1"', 'data-pg-sum="1"', 'data-pg-anchor="top"', 'class="pg-tiles"', 'data-pg-slot="mix"', 'data-pg-anchor="mix"',
    'data-pg-slot="detail"', 'class="pg-notes"'].map((needle) => { const i = html.indexOf(needle); assert.ok(i >= 0, needle); return i; });
  assert.deepEqual(order, order.slice().sort((a, b) => a - b));            // every gauge's chart comes before the combined chart and the gauge in full
  assert.match(plain(html), /Every gauge, its whole record 23 charts, each from its first reading \(the oldest starts in Mar 1991\) to its newest/);
  assert.match(html, /data-pg-detail="rde"/);
  assert.equal(count(html, /aria-pressed="true"/g), 5);                    // the open gauge's card and its row, the range, the two views in use
  assert.match(plain(html), /What it is\. How far the federal funds rate moves when reserves change/);
  assert.match(plain(html), /source: Federal Reserve Bank of New York \. \(c\) Federal Reserve Bank of New York\. Content from the New York Fed subject to the Terms of Use at newyorkfed\.org\./);
  assert.match(html, /data-pg-jump="top">↑ every gauge<\/button>/);
  assert.equal(count(html, /<li>/g), D.notes.length);
  assert.match(plain(J.render(D, Object.assign({}, STATE, { open: 'nothing' }))), /Reserve demand elasticity/);   // an unknown gauge opens the first
  assert.ok(html.length < 700000, String(html.length));
});

test('a document of the first version still draws: thirteen gauges, no combined view', () => {
  const old = JSON.parse(JSON.stringify(D));
  delete old.combined;
  old.gauges = old.gauges.filter((g) => !['repo_spike', 'bill4w', 'dxy', 'ig_ytw', 'hy_ytw', 'ccc_ytw', 'eurohy_ytw', 'em_ytw', 'btp_bund', 'fx_claims'].includes(g.id));
  old.gauges.forEach((g) => { delete g.mode; delete g.signed; });
  old.groups = old.groups.map((grp) => ({ id: grp.id, name: grp.name, gauges: grp.gauges.filter((id) => old.gauges.some((g) => g.id === id)) }));
  old.n = old.gauges.length;
  const html = J.render(old, STATE);
  assert.deepEqual([old.n, count(html, /class="pg-tile"/g), count(html, /<svg class="pg-mtop"/g), count(html, /data-pg-jump="mix"/g), count(html, /class="pg-detail"/g)], [13, 13, 0, 0, 1]);
  assert.match(plain(J.tile(old, old.gauges.find((g) => g.id === 'basis_unwind'), false)), /Basis-trade unwind Normal \+6\.6%/);   // the one signed gauge of that version keeps its sign
});

test('the page carries the block at the top, right under its header, and the script before the page kits', () => {
  const at = (needle) => { const i = PAGE.indexOf(needle); assert.ok(i >= 0, needle); return i; };
  const block = at('<section id="plumbing-gauges" data-plumbing-gauges');
  assert.ok(at('<h1>Plumbing & Stress') < block && block < at('<div data-glance="plumbing"></div>') && block < at('<div id="composite"') && block < at('<div class="layers">'));
  assert.match(PAGE, /<a href="\/master-rank\.html">Action Items<\/a>\n      <\/div>\n    <\/div>\n    <section id="plumbing-gauges" data-plumbing-gauges data-jh-sec="1\.11" aria-label="More plumbing gauges"><\/section>\n<div data-glance="plumbing"><\/div>/);
  // its number is pinned: on a phone the numbering reads this page's blocks by size and numbers them by position, and an
  // unpinned block took a number there and pushed the ones after it (seen live by ops 7268)
  assert.equal(count(PAGE, /data-plumbing-gauges/g), 1);
  assert.ok(at('<div class="container">') < block);                        // still inside the container: its key and its section number do not change
  const script = at('<script src="/jh-plumbing-gauges.js?v=');
  assert.ok(at('/jh-eurodollar-research.js') < script && script < at('<script src="/jh-glance.js'));
  assert.match(PAGE, /<script src="\/jh-glance\.js\?v=[0-9a-z]+" defer><\/script>\n<div data-jed="plumbing"><\/div>\n<script src="\/jh-engine-data\.js/);   // the kits' mounts untouched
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
  assert.deepEqual([J.MIXES.map((r) => r[0]), J.HEATS.map((r) => r[0])], [['count', 'share'], ['level', 'rank']]);
  assert.equal(count(SRC, /\\x40media/g), 2);                              // its two width rules, written without the sign
  // On a phone the heading wraps tall; the site's numbering then took the heading and the body for two numbered panels
  // and left three badges in the block (seen live by ops 7268). One wrapper keeps the block a single panel at any width.
  assert.match(SRC, /host\.innerHTML = '<div class="pg-wrap">' \+ head\(\) \+ '<div data-pg-body="1"><\/div><\/div>';/);
  const years = (J.mix(D, STATE).match(/<span(?: class="pg-y5")? style="left:[0-9.]+%">\d{4}<\/span>/g) || []).map((x) => [x.slice(-11, -7), /pg-y5/.test(x)]);
  assert.deepEqual(years, [['1995', true], ['2000', false], ['2005', true], ['2010', false], ['2015', true], ['2020', false], ['2025', true]]);   // a phone keeps the decades
});
