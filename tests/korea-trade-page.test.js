'use strict';
// The Korea trade page (korea-trade.html + jh-korea-trade.js) against the bank's own dry run on the ministry's real
// board: tests/fixtures/korea-trade.json.gz is justhodl-korea-trade's reading of 2026-12-07 (ops 7326) - November 2026
// as the newest month, a record from January 2025 with four months the bank could not read (left empty), twenty
// products, nine regions and the memory contract prices the release quotes.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-korea-trade.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'korea-trade.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'korea-trade.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-korea-trade.js'), 'utf8');
const copy = () => JSON.parse(JSON.stringify(DOC));

test('figures read as figures: signed growth, plain shares, dollars and months by name', () => {
  assert.deepEqual([F.pct(264.9, 1), F.pct(-2.8, 1), F.pct(0, 1), F.pct(null)], ['+264.9%', '−2.8%', '0.0%', '–']);
  assert.deepEqual([F.share(51.78, 1), F.share(undefined)], ['51.8%', '–'], 'a share carries no plus sign');
  assert.deepEqual([F.bn(62.98, 2), F.bn(121.64), F.bn(-3.2), F.bn(NaN), F.usd(51, 1)], ['$62.98bn', '$121.6bn', '−$3.2bn', '–', '$51.0']);
  assert.deepEqual([F.monthName('2026-11'), F.monthName('x')], ['November 2026', '–']);
});

test('the glance tiles are the bank\'s own figures for the newest month', () => {
  const t = F.tiles(DOC);
  assert.deepEqual(t.map((x) => x.id), ['exports', 'chips', 'share', 'rest', 'balance', 'memory']);
  assert.deepEqual(t.map((x) => x.value), ['$121.6bn', '$63.0bn', '51.8%', '+34.9%', '$48.6bn', '$51.0']);
  assert.equal(t[0].sub, '+100.2% on the year');
  assert.equal(t[1].sub, '+264.9% on the year · $17.3bn a year earlier');
  assert.equal(t[2].sub, '28.4% a year earlier');
  assert.deepEqual(t[2].meter, { at: 51.78, text: 'of every $100 exported, $52 were semiconductors' });
  assert.equal(t[4].sub, 'imports $73.0bn · +42.4% on the year');
  assert.equal(t[5].sub, '$45.0 in July 2026 · NAND 128Gb $28.2');
  const html = F.tilesHtml(DOC);
  assert.equal((html.match(/class="kt-tile"/g) || []).length, 6);
  assert.equal((html.match(/class="kt-meter"/g) || []).length, 1);
  const none = copy(); delete none.memory; none.chips.rounded = true;
  assert.deepEqual(F.tiles(none).map((x) => x.id), ['exports', 'chips', 'share', 'rest', 'balance']);
  assert.match(F.tiles(none)[1].sub, /whole numbers in the release$/);
});

test('the status line names the month, when it was posted, and a stale or missing reading', () => {
  const s = F.statusHtml(DOC);
  assert.match(s, /^<b>November 2026<\/b> is the newest month released, on 1 December 2026 · Korea exported \$121\.6bn in 2026-11/);
  assert.ok(!/kt-warn/.test(s));
  const old = copy(); old.stale = true; old.months_behind = 4;
  assert.match(F.statusHtml(old), /class="kt-warn">That month is 4 months back/);
  assert.match(F.statusHtml({ ok: false, why: 'no monthly release has been read' }), /^<b>No reading yet\.<\/b> no monthly release has been read$/);
  assert.match(F.statusHtml(null), /The engine has not written one/);
});

test('time is drawn true: every month from the first to the last, the ones not read as empty rows', () => {
  const m = F.months(DOC);
  assert.equal(m[0].m, '2025-01');
  assert.equal(m[m.length - 1].m, '2026-11');
  assert.equal(m.length, 23);
  assert.deepEqual(m.filter((r) => r.missing).map((r) => r.m), ['2025-12', '2026-05', '2026-06', '2026-08']);
  const nov = m[m.length - 1];
  assert.deepEqual([nov.chips, nov.exports, nov.rest, nov.share, nov.exact], [62.98, 121.64, 58.66, 51.78, true]);
  assert.equal(m.find((r) => r.m === '2025-03').exact, false, 'a month taken from a later release\'s line is marked');
  assert.deepEqual(F.months({}), []);
});

test('each chart draws its own rows and breaks its line where a month was not read', () => {
  assert.deepEqual(Object.keys(F.CHARTS), ['chips', 'growth', 'share', 'memory']);
  const chips = F.chartData(DOC, 'chips');
  assert.deepEqual([chips.keys[0], chips.keys[chips.keys.length - 1], chips.keys.length, chips.series.length], ['2025-01', '2026-11', 23, 2]);
  assert.equal(chips.series[0].values[chips.keys.indexOf('2026-08')], null);
  assert.deepEqual(chips.series.map((s) => s.ink), [F.INK[0], F.INK[1]]);
  const mem = F.chartData(DOC, 'memory');
  assert.deepEqual([mem.keys, mem.series[0].values, mem.series[1].values[4]], [['2026-07', '2026-08', '2026-09', '2026-10', '2026-11'], [45, 46.5, 48, 50, 51], 28.2]);
  const svg = F.lineSvg(DOC, 'growth', 640);
  assert.match(svg, /<svg class="kt-chart" viewBox="0 0 640 250"/);
  assert.ok((svg.match(/<polyline/g) || []).length >= 4, 'runs of months, not one line through the gaps');
  assert.ok((svg.match(/class="kt-lone"/g) || []).length >= 1, 'a month alone between two gaps is a dot');
  assert.ok(!/stroke-width="[3-9]"/.test(svg), 'thin lines');
  assert.match(svg, /class="kt-legend"/);
  assert.match(svg, /\+264\.9% Nov 26/);
  assert.match(svg, /\+100\.2% Nov 26/);
  assert.equal((svg.match(/class="kt-key"/g) || []).length, 2, 'each end figure carries its series\' dot');
  assert.match(F.lineSvg(DOC, 'chips', 336), /viewBox="0 0 336 230"/, 'drawn as wide as its box');
  assert.ok(!/class="kt-legend"/.test(F.lineSvg(DOC, 'share', 640)), 'one series needs no legend');
  assert.equal(F.lineSvg({ history: [] }, 'chips', 640), '');
  assert.equal(F.lineSvg({ history: DOC.history }, 'memory', 640), '');
});

test('the hover line reads one month and says when it was not read', () => {
  const data = F.chartData(DOC, 'growth');
  assert.match(F.tipText(data, data.keys.indexOf('2026-11')), /^<b>November 2026<\/b> <span><i style="background:#c98500"><\/i>Semiconductor exports \+264\.9%<\/span>/);
  assert.match(F.tipText(data, data.keys.indexOf('2026-08')), /Semiconductor exports not read/);
  assert.equal(F.tipText(data, 99), '');
  assert.match(F.tipText(F.chartData(DOC, 'memory'), 4), /DRAM \$51\.0<\/span>.*NAND flash \$28\.2/);
});

test('products and regions are listed largest first with their share of all exports', () => {
  const html = F.partsHtml(DOC.items, DOC.exports.usd_bn, 'products');
  assert.equal((html.match(/<tr>/g) || []).length, 21, 'a header row and twenty products');
  assert.match(html, /<tbody><tr><td class="l">Semiconductors <span class="kt-ko">반도체<\/span><\/td><td>\$62\.98bn<\/td><td>\+264\.9%<\/td><td>51\.8%<\/td>/);
  assert.ok(html.indexOf('Computers') < html.indexOf('Autos') && html.indexOf('Autos') < html.indexOf('Home appliances'));
  assert.match(html, /class="kt-total"><td class="l">These products together<\/td><td>\$111\.6bn<\/td><td><\/td><td>91\.7%/);
  assert.match(html, /Auto parts <span class="kt-ko">자동차부품<\/span><\/td><td>\$1\.7bn<\/td><td>\+9\.0%/, 'a whole-number figure is not given a false decimal');
  const reg = F.partsHtml(DOC.regions, DOC.exports.usd_bn, 'regions');
  assert.match(reg, /<tbody><tr><td class="l">China <span class="kt-ko">중국<\/span><\/td><td>\$30\.6bn<\/td><td>\+154\.0%<\/td><td>25\.2%/);
  assert.match(reg, /Middle East[^$]+\$1\.8bn<\/td><td>−17\.0%/);
  assert.match(F.partsHtml([], 100, 'regions'), /gives no table of regions/);
});

test('the figures table shows the newest months first, the empty months as empty, and opens whole', () => {
  const some = F.figuresHtml(DOC, 18), all = F.figuresHtml(DOC);
  assert.equal((some.match(/<tr[ >]/g) || []).length, 19);
  assert.equal((all.match(/<tr[ >]/g) || []).length, 24);
  assert.match(some, /<tbody><tr><td class="l">November 2026<\/td><td>\$121\.6bn<\/td><td>\+100\.2%<\/td><td>\$62\.98bn<\/td><td>\+264\.9%<\/td><td>51\.8%<\/td><td>\$48\.6bn<\/td><td class="l">its own release<\/td>/);
  assert.equal((all.match(/class="kt-missing"/g) || []).length, 4);
  assert.match(all, /<tr class="kt-missing"><td class="l">August 2026<\/td><td colspan="6" class="l">not read/);
  assert.match(all, /March 2025<\/td><td>\$58\.1bn<\/td><td>\+3\.0%<\/td><td>\$13\.1bn\*<\/td>/, 'a whole-number month is starred');
  assert.match(all, /\* a whole number of 억 달러/);
  assert.match(F.figuresHtml({}), /No month has been read/);
});

test('the ministry is credited with its licence and its links, and nothing else is linked', () => {
  const html = F.sourcesHtml(DOC);
  assert.match(html, /<b>Ministry of Trade, Industry and Resources \(산업통상부\), Republic of Korea<\/b>/);
  assert.match(html, /free use with the source named \(공공누리 1유형, 출처표시\)/);
  const links = [...html.matchAll(/href="([^"]+)"/g)].map((m) => m[1]);
  assert.deepEqual(links, ['https://www.motir.go.kr/kor/article/ATCL3f49a5a8c', 'https://www.motir.go.kr/kor/article/ATCL3f49a5a8c/172476/view']);
  assert.match(html, /The newest month, November 2026, was read from the release&#39;s page, posted 1 December 2026\./);
  assert.match(html, /What this is not:<\/b> a forecast, a score or advice/);
  assert.match(html, /Months the board lists whose release has not been read yet \(23\): Jul 23, Aug 23/);
  assert.match(html, /<summary>23 notes from the last run<\/summary>/);
  const odd = copy(); odd.publisher.link = 'https://example.com/x'; odd.release.link = 'javascript:alert(1)'; odd.problems = ['<img src=x onerror=1>'];
  const safe = F.sourcesHtml(odd);
  assert.ok(!/href=/.test(safe) && !/<img/.test(safe), 'a link that is not the ministry\'s is not drawn; text is escaped');
});

test('every chart carries the ministry as its source, with a link to its press board, like the world chip sales page', () => {
  const c = F.creditHtml(DOC);
  assert.match(c, /^<p class="kt-credit">Source: Ministry of Trade, Industry and Resources, Republic of Korea, monthly exports and imports releases, through November 2026 · <a href="https:\/\/www\.motir\.go\.kr\/kor\/article\/ATCL3f49a5a8c"/);
  const odd = copy(); odd.publisher.link = 'https://example.com/x';
  assert.ok(!/href=/.test(F.creditHtml(odd)), 'only the ministry\'s own link is drawn');
  assert.match(F.creditHtml({}), /Source: Korea&#39;s Ministry of Trade, Industry and Resources, monthly exports/);
});

test('the page has its sections, its hosts and the script, and the script keeps the data colours to itself', () => {
  for (const id of ['kt-status', 'kt-tiles', 'kt-chips', 'kt-growth', 'kt-share', 'kt-memory', 'kt-items', 'kt-regions', 'kt-figures', 'kt-figures-count', 'kt-figures-open', 'kt-sources']) {
    assert.ok(PAGE.includes('id="' + id + '"'), id);
  }
  assert.equal((PAGE.match(/<section id="s-[a-z]+" data-jh-sec="\d"/g) || []).length, 7);
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-korea-trade">/);
  assert.match(PAGE, /<script src="\/jh-korea-trade\.js\?v=\d{8}[a-z]"><\/script>/);
  assert.match(PAGE, /href="\/boom-stage\.html"/);
  assert.ok(!/rh-/.test(PAGE), 'no class of the page it was modelled on');
  assert.match(SRC, /^\/\* jh-reskin-skip/);
  assert.deepEqual(F.INK, ['#c98500', '#3987e5', '#d95926']);
  assert.equal(F.KEY, 'data/korea-trade.json');
  assert.ok(!/https?:\/\/(?!justhodl\.ai|www\.motir\.go\.kr|www\.w3\.org)/.test(SRC.replace(/\/\^https:\\\/\\\/www\\\.motir\\\.go\\\.kr\\\/\//, '')), 'the script names no other host');
});
