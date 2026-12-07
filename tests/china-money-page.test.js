'use strict';
// The China money and credit page (china-money.html + jh-china-money.js) against a document made by the engine's own
// code: tests/fixtures/china-money.json.gz is justhodl-china-money's reading of the People's Bank's own tables of 2016,
// 2019, 2025 and 2026 (so the history has holes, as a young bank's would).
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const F = require(path.join(R, 'jh-china-money.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'china-money.json.gz'))).toString('utf8'));
const PAGE = fs.readFileSync(path.join(R, 'china-money.html'), 'utf8');
const SRC = fs.readFileSync(path.join(R, 'jh-china-money.js'), 'utf8');

test('figures read as figures: signed percent and points, trillion yuan, months by name', () => {
  assert.deepEqual([F.pct(7.14, 2), F.pct(-0.6, 1), F.pct(0, 1), F.pct(null)], ['+7.14%', '−0.6%', '0.0%', '–']);
  assert.deepEqual([F.pts(-1.33), F.pts(0.54), F.pts(undefined)], ['−1.33', '+0.54', '–']);
  assert.deepEqual([F.trn(469.16), F.trn(-0.585, 2), F.trn(1.14, 2), F.trn(NaN)], ['¥469.2 trn', '−¥0.58 trn', '¥1.14 trn', '–']);
  assert.deepEqual([F.trn(-0.001, 2), F.trn(0.004, 2), F.trn(0, 2), F.trn(-0.006, 2)], ['≈ 0', '≈ 0', '¥0.00 trn', '−¥0.01 trn'], 'never a signed zero');
  assert.deepEqual([F.monthName('2026-10'), F.monthName('x')], ['October 2026', '–']);
});

test('the glance tiles are the engine\'s own figures', () => {
  const t = F.tiles(DOC);
  assert.deepEqual(t.map((x) => x[0]), ['Broad money (M2)', 'Narrow money (M1)', 'Narrow less broad', 'Financing outstanding', 'New financing, 12 months', 'Credit impulse',
    'Government bonds\' share', 'Other than government bonds']);
  assert.equal(t[0][1], '+7.14%');
  assert.match(t[0][2], /^¥359\.1 trn · slowing · a year ago not held$/, 'a figure the document does not hold is said so, not drawn as a dash that reads as zero');
  assert.equal(t[1][1], '+4.37%');
  assert.match(t[1][2], /a year ago \+6\.17%$/);
  assert.equal(t[2][1], '−2.76 pts');
  assert.equal(t[3][1], '+7.2%');
  assert.match(t[3][2], /^¥469\.2 trn · slowing · a year ago \+8\.5%$/);
  assert.equal(t[4][1], '¥33.3 trn');
  assert.match(t[4][2], /^no earlier twelve months held · this month ¥1\.14 trn$/);
  assert.deepEqual([t[5][1], t[5][2]], ['–', 'needs two years of flows and a balance two years back'], 'no impulse in this fixture (2024 is not held): a dash and why, never a zero');
  assert.equal(t[6][1], '40.2%');
  assert.equal(t[7][1], '+5.2%');
  const html = F.tilesHtml(DOC);
  assert.equal((html.match(/class="cm-tile"/g) || []).length, 8);
});

test('the status line names the month, the day it was first seen and a stale reading', () => {
  const s = F.statusHtml(DOC);
  assert.match(s, /^<b>October 2026<\/b> is the newest month the People's Bank of China has published \(first seen here on 13 November 2026\)\./);
  assert.match(s, /\)\. Broad money \+7\.14% on the year/, 'the sentence begins with a capital');
  assert.match(s, /The bank publishes a month about the 10th to the 15th of the next\.$/);
  const stale = F.statusHtml({ ...DOC, stale: true, months_behind: 5, problems: ['the statistics root: HTTPError 403'] });
  assert.match(stale, /<b class="cm-warn">Stale: the newest month is 5 months old\.<\/b>/);
  assert.match(stale, /At the last check: the statistics root: HTTPError 403/);
  assert.match(F.statusHtml({ ok: false, why: 'no month holds both' }), /^<b>No reading yet\.<\/b> no month holds both$/);
  assert.match(F.statusHtml(null), /has not published its first document/);
});

test('a chart begins at its first published month, keeps a hole as a hole and writes the last figure at the line\'s end', () => {
  const d = F.chartData(DOC.history, 'money');
  assert.equal(d.months[0], '2025-01', 'the first month any series has: narrow money has its comparable 2024 base, broad money has no base before 2026 in this fixture');
  assert.equal(d.series.length, 2);
  assert.deepEqual(d.series.map((s) => s.ink), F.INK, 'the first series is always the first colour: by position, never by rank');
  assert.equal(d.series[0].values.length, d.months.length);
  const svg = F.lineSvg(DOC.history, 'money');
  assert.match(svg, /^<div class="cm-legend"><span><i style="background:#c98500"><\/i>Broad money \(M2\)<\/span><span><i style="background:#3987e5"><\/i>Narrow money \(M1\)<\/span><\/div><svg class="cm-chart"/);
  const lines = svg.match(/<polyline[^>]+>/g) || [];
  assert.ok(lines.length >= 2 && lines.every((l) => /stroke-width="2"/.test(l)), 'thin lines');
  assert.deepEqual([lines.filter((l) => l.includes('#c98500')).length, lines.filter((l) => l.includes('#3987e5')).length], [1, 1]);
  const gap = F.lineSvg({ months: ['2026-01', '2026-02', '2026-03', '2026-04', '2026-05', '2026-06'], m2_yoy: [9, 8.9, null, null, 8.5, 8.0], m1_yoy: [4.9, 5.9, 5.1, 5.0, 5.5, 4.0] }, 'money');
  assert.equal((gap.match(/<polyline[^>]+#c98500[^>]+>/g) || []).length, 2, 'two months without figures between two runs: two lines, no bridge across the hole');
  assert.equal((gap.match(/<polyline[^>]+#3987e5[^>]+>/g) || []).length, 1);
  assert.match(svg, /<text class="cm-val"[^>]*>\+7\.1% Oct 26<\/text>/);
  assert.match(svg, /<text class="cm-val"[^>]*>\+4\.4% Oct 26<\/text>/);
  assert.ok(!/<text class="cm-val"[^>]*fill="#(c98500|3987e5)"/.test(svg), 'figures are written in the text colour, the mark beside them carries the series');
  assert.match(svg, /data-cm-chart="money" data-w="640"/);
  assert.match(F.lineSvg(DOC.history, 'money', 340), /viewBox="0 0 340 230"[^>]*data-w="340"/, 'on a phone the drawing is as wide as its box, so its figures stay readable');
  assert.match(F.lineSvg(DOC.history, 'money', 5000), /viewBox="0 0 1000 250"/);
  assert.match(svg, /<div class="cm-tip" data-cm-tip="money">/);
  assert.ok(!svg.includes('NaN') && !svg.includes('undefined') && !svg.includes('Infinity'));
  const one = F.lineSvg(DOC.history, 'flow');
  assert.ok(!one.includes('cm-legend'), 'a single series needs no legend: the heading names it');
  assert.match(one, /¥33\.3 trn Oct 26</);
  assert.equal(F.lineSvg({ months: ['2026-10'], m2_yoy: [7.1] }, 'money'), '');
  assert.equal(F.lineSvg({}, 'money'), '');
  assert.equal(F.lineSvg(DOC.history, 'nothing'), '');
});

test('the impulse is drawn about zero with a colour for each side, and is absent when the document has none', () => {
  assert.equal(F.impulseSvg(DOC.history), '', 'no impulse in this fixture: no empty frame is drawn');
  const months = [], pp = [];
  for (let i = 0; i < 36; i++) { months.push((2024 + Math.floor(i / 12)) + '-' + String(i % 12 + 1).padStart(2, '0')); pp.push(i < 6 ? null : Math.round((Math.sin(i / 5) * 2) * 100) / 100); }
  const svg = F.impulseSvg({ months, credit_impulse_pp: pp });
  const bars = svg.match(/<rect [^>]+>/g) || [];
  assert.equal(bars.length, 30, 'a bar a published month, none for the six without');
  assert.ok(bars.some((b) => b.includes('#3987e5')) && bars.some((b) => b.includes('#d95926')));
  assert.match(svg, /above zero: credit is quickening/);
  assert.match(svg, /below zero: it is slowing/);
  assert.match(svg, /stroke="#4a463a"/, 'the zero line is drawn');
  const tip = F.tipText(F.chartData({ months, credit_impulse_pp: pp }, 'impulse'), 3);
  assert.match(tip, /^<b>October 2024<\/b> <span><i style="background:#(3987e5|d95926)"><\/i>Credit impulse [+−]\d\.\d\d pts<\/span>$/);
});

test('the hover line reads a month\'s figures and says when one is not published', () => {
  const d = F.chartData(DOC.history, 'money');
  const last = d.months.length - 1;
  assert.match(F.tipText(d, last), /^<b>October 2026<\/b> <span><i style="background:#c98500"><\/i>Broad money \(M2\) \+7\.14%<\/span><span><i style="background:#3987e5"><\/i>Narrow money \(M1\) \+4\.37%<\/span>$/);
  const hole = d.months.indexOf('2025-06');
  assert.ok(hole > 0);
  assert.match(F.tipText(d, hole), /Broad money \(M2\) not published/);
  assert.equal(F.tipText(d, -1), '');
  assert.equal(F.tipText(d, 9999), '');
  assert.equal(F.tipText(null, 0), '');
});

test('the components table lists every component with the bank\'s total under them', () => {
  const html = F.componentsHtml(DOC);
  const rows = html.match(/<tr>(?!<th)[\s\S]*?<\/tr>/g) || [];
  assert.equal(rows.length, 10);
  assert.match(rows[0], /^<tr><td class="l">RMB loans<\/td><td>¥279\.31 trn<\/td><td>59\.5%<\/td><td>\+4\.6%<\/td><td>−¥0\.58 trn<\/td><td>¥12\.30 trn<\/td><td>–<\/td><\/tr>$/);
  assert.match(rows[1], /Government bonds<\/td><td>¥106\.41 trn<\/td><td>22\.7%<\/td><td>\+14\.4%/);
  assert.match(html, /<tr class="cm-total"><td class="l">All financing \(the bank's total\)<\/td><td>¥469\.16 trn<\/td><td>100\.0%<\/td><td>\+7\.2%<\/td>/);
  assert.match(F.componentsHtml({}), /not in this document/);
});

test('the figures table shows the newest months first and opens whole', () => {
  const some = F.figuresHtml(DOC, 24);
  const rows = some.match(/<tr><td class="l">[\s\S]*?<\/tr>/g) || [];
  assert.equal(rows.length, 24);
  assert.match(rows[0], /^<tr><td class="l">Oct 2026<\/td><td>\+7\.14%<\/td><td>\+4\.37%<\/td><td>\+10\.70%<\/td><td>\+7\.2%<\/td><td>\+5\.2%<\/td><td>1\.14<\/td><td>33\.31<\/td><td>–<\/td><\/tr>$/);
  const all = F.figuresHtml(DOC);
  assert.equal((all.match(/<tr><td class="l">/g) || []).length, DOC.history.months.length);
  assert.match(all, /<td class="l">Jan 2016<\/td><td>–<\/td>/, 'a month without a base a year back shows a dash for growth');
});

test('the notes carry the engine\'s own words and link only to the bank\'s own site', () => {
  const html = F.notesHtml(DOC);
  assert.equal((html.match(/<li>/g) || []).length, DOC.notes.length + 1);
  assert.match(html, /nothing is estimated and a month it has not published is absent/);
  assert.match(html, /<a href="https:\/\/www\.pbc\.gov\.cn\/diaochatongjisi\/116219\/116319\/index\.html" target="_blank" rel="noopener">its statistics pages<\/a>/);
  assert.equal((html.match(/attachDir/g) || []).length, 3);
  const odd = F.notesHtml({ ...DOC, source: { publisher: '<img src=x>', page: 'javascript:alert(1)' }, tables: { money: { address: 'https://evil.example/x.htm' } } });
  assert.ok(!odd.includes('<img') && !odd.includes('javascript:') && !odd.includes('evil.example'), 'an address that is not the bank\'s is not made a link, and text is written as text');
});

test('the page has its sections, its hosts and the script, and the script keeps the data colours to itself', () => {
  for (const id of ['cm-status', 'cm-tiles', 'cm-money', 'cm-financing', 'cm-impulse', 'cm-flow', 'cm-components', 'cm-figures', 'cm-figures-count', 'cm-figures-open', 'cm-notes']) {
    assert.equal((PAGE.match(new RegExp('id="' + id + '"', 'g')) || []).length, 1, id);
  }
  assert.deepEqual((PAGE.match(/data-jh-sec="(\d+)"/g) || []).map((x) => x.replace(/\D/g, '')), ['1', '2', '3', '4', '5', '6']);
  assert.match(PAGE, /<script src="\/jh-china-money\.js\?v=[0-9a-z]+"><\/script>/);
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-china-money">/);
  assert.match(PAGE, /minmax\(min\(520px,100%\),1fr\)/, 'two charts side by side on a desk, one under the other on a phone, never wider than the screen');
  assert.match(SRC, /jh-reskin-skip/);
  assert.ok(!/#(c98500|3987e5|d95926)/i.test(PAGE), 'the series colours live in the script, where the build leaves them alone');
  assert.ok(!SRC.includes('<script') && !SRC.includes('innerHTML = d') && !/eval\(|new Function/.test(SRC));
  assert.equal(F.KEY, 'data/china-money.json');
});
