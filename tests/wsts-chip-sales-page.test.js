'use strict';
// The world chip sales page (wsts-chip-sales.html + jh-wsts-chip-sales.js) against the bank's own dry run on WSTS's
// real workbook: tests/fixtures/wsts-chip-sales.json.gz is justhodl-wsts-chip-sales's reading of 2026-12-11 (ops 7456),
// rows from 2018. Figures: WSTS, Historical Billings Report (public monthly data). WSTS's terms (2026-12-11): WSTS is
// named and linked wherever the figures appear, and the figures never go to an online AI service.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-wsts-chip-sales.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'wsts-chip-sales.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'wsts-chip-sales.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-wsts-chip-sales.js'), 'utf8');
const WSTS = 'https://www.wsts.org/67/Historical-Billings-Report';

test('figures read as figures', () => {
  assert.deepEqual([F.pct(149.88, 1), F.pct(-21.27, 1), F.pct(null)], ['+149.9%', '−21.3%', '–']);
  assert.deepEqual([F.bn(182.695), F.bn(1582.88, 0), F.bn(NaN)], ['$182.7bn', '$1.58tn', '–']);
  assert.equal(F.monthName('2026-10'), 'October 2026');
});

test('the glance tiles are WSTS\'s figures for the newest month and the cycle\'s place', () => {
  const t = F.tiles(DOC);
  assert.deepEqual(t.map((x) => x.id), ['month', 'mma', 'twelve', 'ytd', 'stage', 'phase']);
  assert.deepEqual(t.slice(0, 2).map((x) => x.value), ['$174.5bn', '$182.7bn']);
  assert.equal(t[1].sub, '+149.9% on the year');
  assert.equal(t[4].value, 'growing faster');
  assert.equal(t[5].value, '36 months');
});

test('WSTS is named and linked on the page, under every chart and under every table', () => {
  assert.match(PAGE, /World Semiconductor Trade Statistics \(WSTS\), Historical Billings Report/);
  assert.ok(PAGE.includes('href="' + WSTS + '"'));
  const c = F.credit(DOC);
  assert.ok(c.includes('href="' + WSTS + '"') && c.includes('World Semiconductor Trade Statistics (WSTS)'));
  assert.ok(c.includes('published 1 December 2026'));
  const mounts = (SRC.match(/\+ credit\(D\)/g) || []).length;
  assert.ok(mounts >= 5, 'status, every chart, phases, regions and figures carry the credit: ' + mounts);
  const src = F.sourcesHtml(DOC);
  assert.ok(src.includes(WSTS) && src.includes('WSTS-Historical-Billings-Report'));
  assert.match(src, /online AI service/);
  assert.equal(F.credit({ source: { page: 'https://evil.example/' } }).includes('evil'), false, 'only a wsts.org address is linked');
});

test('no AI on this page: no AI panel, nothing sent anywhere', () => {
  assert.equal(/<script[^>]+jh-page-ai/.test(PAGE), false);
  assert.match(PAGE, /<meta name="jh-no-ai"/);
  assert.equal(/fetch\([^)]*(openai|anthropic|x\.ai|bedrock|\/ai\b|llm)/i.test(SRC), false);
  assert.equal(/method:\s*["']POST/i.test(SRC), false, 'the module only reads');
});

test('the chip cycle reading shows every input with whose figures it is', () => {
  const h = F.cycleHtml(DOC);
  assert.match(h, /expanding; the reads split on whether it is speeding up or slowing/);
  assert.match(h, /3 of 3 reads growing on the year/);
  for (const link of ['/wsts-chip-sales.html', '/korea-trade.html', '/taiwan-revenue.html']) assert.ok(h.includes('href="' + link + '"'), link);
  assert.ok(h.includes('href="' + WSTS + '"'));
});

test('charts draw the history, with downturns shaded on the cycle chart', () => {
  const g = F.lineSvg(DOC, 'growth', 'all', 900);
  assert.match(g, /data-ws-chart="growth"/);
  assert.ok((g.match(/class="ws-band"/g) || []).length >= 1, 'the 2019 and 2022-23 downturns are in the fixture');
  for (const id of ['world', 'regions']) assert.match(F.lineSvg(DOC, id, '10', 700), new RegExp('data-ws-chart="' + id + '"'));
  assert.equal(F.rows(DOC, '5').length, 60);
  assert.equal(F.chartData(DOC, 'world', '5').keys.slice(-1)[0], '2026-10');
});

test('tables: phases newest first, regions, month by month', () => {
  const p = F.phasesHtml(DOC, 12);
  assert.match(p, /upturn \(now\)/);
  assert.match(p, /running/);
  const r = F.regionsHtml(DOC);
  for (const name of ['Americas', 'Europe', 'Japan', 'Asia Pacific', 'Worldwide']) assert.ok(r.includes(name), name);
  const f = F.figuresHtml(DOC, 24);
  assert.equal((f.match(/<tr>/g) || []).length, 25, 'the header row and 24 months');
  assert.ok(f.indexOf('October 2026') < f.indexOf('September 2026'));
});

test('a missing reading says so', () => {
  assert.match(F.statusHtml({ ok: false, why: 'x' }), /No reading yet/);
  assert.match(F.statusHtml(DOC), /October 2026<\/b> is the newest month WSTS has published/);
});
