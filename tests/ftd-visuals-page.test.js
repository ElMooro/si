'use strict';
// Khalid, 2026-12-15: "The fails to deliver engine needs a lot of visuals to process its data and this chart and these data from
// financial research are missing and they should be one of the corners of this engine". The chart is the OFR's view of the New
// York Fed's Primary Dealer Statistics fails by security type. The desk already banks every one of those series weekly since July
// 1990 (dealers.json); jh-ftd-visuals.js shows them on the desk's main view and adds the pictures, measuring nothing new.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const V = require(path.join(R, 'jh-ftd-visuals.js'));
const load = (f) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', f))).toString('utf8'));
const D = load('dealer-fails.json.gz').dealers, H = load('ftd-market-history.json.gz').market, F = load('fails-to-deliver.json.gz').desk;
const PAGE = fs.readFileSync(path.join(R, 'fails-to-deliver.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-ftd-visuals.js'), 'utf8');
const at = (d) => D.weeks.indexOf(d);

test('every security type the OFR charts, made only from the New York Fed columns the desk banks', () => {
  assert.deepEqual(V.SERIES.map((s) => s.key), ['all', 'treasury', 'treasury_ex_tips', 'tips', 'agency_gse', 'agency', 'mbs', 'corporate', 'corporate_only', 'other_mbs']);
  for (const s of V.SERIES) for (const p of s.parts) for (const side of ['deliver', 'receive']) assert.ok(Array.isArray(D.cols[p + '.' + side]), p + '.' + side);
  const i = at('2008-10-01');
  assert.equal(V.seriesOf(D, 'agency_gse', 'deliver')[i], D.cols['agency.deliver'][i] + D.cols['mbs.deliver'][i]);
  assert.equal(V.seriesOf(D, 'treasury', 'receive')[i], D.cols['treasury.receive'][i]);
  assert.deepEqual(['all', 'treasury', 'corporate', 'tips', 'other_mbs'].map((k) => V.cardData(D, k).deliver.first), ['2001-07-04', '1990-07-04', '2001-07-04', '2013-04-03', '2013-04-03']);
  assert.equal(V.seriesOf(D, 'all', 'deliver')[at('1995-01-04')], null, 'no total before corporate securities were reported');
});

test('averages and the change on a year are the page\'s only arithmetic', () => {
  assert.deepEqual(V.avg4([1, 2, 3, 4, 5, null, 7, 8, 9]), [null, null, null, 2.5, 3.5, null, null, null, null]);
  const a = Array.from({ length: 60 }, (_, i) => (i < 52 ? 100 : 150));
  assert.equal(V.yoySeries(a)[58], 50);
  assert.deepEqual(V.monthly(['2026-01-07', '2026-01-14', '2026-02-04'], [10, 20, 5]).map((m) => [m.m, m.v]), [['2026-01', 15], ['2026-02', 5]]);
  assert.deepEqual(V.rangeOf(D.weeks, '1996').map((i) => D.weeks[i].slice(0, 4)), ['1996', '2026']);
  assert.deepEqual([V.fmtBn(98932), V.fmtBn(551), V.fmtUsd(537807462.26), V.fmtPct(-2.04, true), V.fmtPct(117.1, true)], ['$98.9bn', '$0.55bn', '$537.8m', '−2.0%', '+117%']);
});

test('the pictures draw from the documents and say where nothing exists', () => {
  const b = V.bigChart(D, { key: 'treasury', range: 'all' });
  assert.ok(b.svg.startsWith('<svg') && b.geo.i0 === 0 && b.geo.i1 === D.weeks.length - 1);
  assert.equal((b.svg.match(/<path /g) || []).length, 2, 'one line for either side');
  assert.ok(b.svg.includes('Lehman'), 'the named stretches of stress are shaded and named');
  assert.ok(V.yoyChart(D, { key: 'treasury' }, b.geo).includes('#c81e4a'));
  assert.equal(V.bigChart(D, { key: 'tips', range: 'all' }).geo.i0, at('2013-04-03'));
  const m = V.mixChart(D, { set: '2013', side: 'deliver', mode: 'share' });
  assert.equal(m.rows[0].m, '2013-04');
  assert.ok(m.rows.every((r) => r.v.length === 6));
  const heat = V.heatRows(D.weeks, V.seriesOf(D, 'treasury', 'deliver'), 'size');
  assert.deepEqual([heat[0].year, heat[heat.length - 1].year], ['2026', '1990']);
  const peak = heat.find((r) => r.year === '2008').cells[9];
  assert.ok(peak.p > 95, 'October 2008 sits near the top of the Treasury record');
  assert.ok(V.heatTable(heat, 'yoy', (v) => String(v)).includes('<table class="fv-heat">'));
  const sr = V.stressRows(H, 'n10k');
  assert.equal(sr[sr.length - 1].year, '2004');
  assert.ok(sr.every((r) => r.cells.length === 12));
  assert.ok(V.stressChart(V.stressMonths(H, 'n10k'), 'n').svg.includes('Change on the same month a year before'));
  const cs = V.classShares(F);
  assert.equal(cs.length, F.dates.length);
  assert.ok(V.classChart(cs).svg.includes('<rect'));
});

test('lists of symbols put the S&P 500 index funds first, then the largest', () => {
  const fake = { boards: { largest_usd: [{ s: 'AAA', k: 'Stock', usd: 9 }, { s: 'IVV', k: 'Fund', usd: 1 }, { s: 'BBB', k: 'Stock', usd: 5 }, { s: 'SPY', k: 'Fund', usd: 2 }] } };
  const r = V.boardRows(fake, 'largest_usd');
  assert.deepEqual(r.rows.map((x) => x.s), ['SPY', 'IVV', 'AAA', 'BBB']);
  assert.equal(r.pinned, 2);
  assert.ok(V.barsHtml(fake, 'largest_usd').includes('data-sym="SPY"'));
  for (const b of V.BOARDS.slice(0, 4)) assert.ok(Array.isArray(F.boards[b[0]]), b[0]);
  // an S&P 500 fund too small for the board still leads it, read from the whole table (only those with a balance)
  const table = { cols: ['s', 'n', 'k', 'sh', 'usd'], rows: [['ZZZ', 'Z', 'Stock', 5, 50], ['VOO', 'Vanguard', 'Fund', 0, 0], ['SPY', 'SPDR', 'Fund', 428, 324047]] };
  const sp = V.spFromTable(table);
  assert.deepEqual(sp.map((x) => x.s), ['SPY']);
  const small = { boards: { largest_usd: [{ s: 'AAA', k: 'Stock', usd: 9e8 }, { s: 'BBB', k: 'Stock', usd: 5e8 }] } };
  const m = V.boardRows(small, 'largest_usd', 20, sp);
  assert.deepEqual(m.rows.map((x) => x.s), ['SPY', 'AAA', 'BBB']);
  assert.equal(m.pinned, 1);
});

test('the page: the dealer corner under At a glance, every section numbered from the registry, one read of the dealers document', () => {
  const ids = [...new Set([...SRC.matchAll(/\$\("([\w-]+)"\)/g)].map((m) => m[1]))];
  for (const id of ids) assert.ok(PAGE.includes('id="' + id + '"'), 'the page has #' + id);
  const fv = [...PAGE.matchAll(/<section id="([\w-]+)" data-jh-sec="(\d+)" data-ftd-view="visuals">/g)].map((m) => [m[1], +m[2]]);
  assert.deepEqual(fv, [['s-fv-pd', 23], ['s-fv-pdchart', 24], ['s-fv-pdmix', 25], ['s-fv-pdheat', 26], ['s-fv-stress', 27], ['s-fv-mix', 28], ['s-fv-top', 29]]);
  const reg = JSON.parse(fs.readFileSync(path.join(R, 'config', 'section-registry.json'), 'utf8')).pages['fails-to-deliver'];
  const n = Object.fromEntries(reg.sections.map((s) => [s.key, +s.n]));
  assert.deepEqual(fv.map((f) => n[f[0]]), [23, 24, 25, 26, 27, 28, 29]);
  assert.ok(reg.next >= 30);
  assert.ok(PAGE.indexOf('id="s-glance"') < PAGE.indexOf('id="s-fv-pd"') && PAGE.indexOf('id="s-fv-pd"') < PAGE.indexOf('id="s-fh-now"'));
  assert.ok(PAGE.indexOf('jh-ftd-history.js?v') < PAGE.indexOf('jh-ftd-visuals.js?v'));
  assert.ok(PAGE.includes('{docP: vis.dealersP}') && fs.readFileSync(path.join(R, 'jh-dealer-fails.js'), 'utf8').includes('opt.docP'));
  assert.ok(SRC.split('\n')[0].includes('jh-reskin-skip'));
  for (const taken of ['data-cls=', 'data-scale=', 'data-sort=', 'data-metric=', 'data-board=', 'data-dlcls=', 'data-fh']) assert.equal(SRC.includes(taken), false, taken);
  assert.equal(V.KEY, 'data/fails-to-deliver/dealers.json');
});
