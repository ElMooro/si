// Khalid 2027-01-02, with photos of 1/FRED:HQMCB10YRP monthly in Copp: "Use this metric to predict us liquidity trend reversal
// in my system". jh-liquidity-turn.js draws data/liquidity-turn.json (justhodl-liquidity-history) on liquidity.html.
// Fixture: the engine's own document of 2027-01-02. His display rules are what is tested here: nothing drawn over the line or its
// newest figure, turns listed beside the chart, the S&P 500 and year change on buttons, the record in plain words.
'use strict';
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('fs');
const zlib = require('zlib');
const path = require('path');
const ROOT = path.join(__dirname, '..');
const J = require(path.join(ROOT, 'jh-liquidity-turn.js'));
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'liquidity-turn', 'liquidity-turn.json.gz'))));
const SRC = fs.readFileSync(path.join(ROOT, 'jh-liquidity-turn.js'), 'utf8');
const PAGE = fs.readFileSync(path.join(ROOT, 'liquidity.html'), 'utf8');
const ST = { view: 'value', under: 'liq', range: 0 };
const val = (p) => (Array.isArray(p) ? p[1] : p && p.value !== undefined ? (Array.isArray(p.value) ? p.value[1] : p.value) : p);

test('plain ASCII, keeps its real green and red, mounted once between the glance and the visuals', () => {
  assert.ok(!/[^\x00-\x7F]/.test(SRC));
  assert.match(SRC, /jh-reskin-skip/);
  assert.equal(J.DOC, '/data/liquidity-turn.json');
  const at = PAGE.indexOf('id="liquidity-turn"');
  assert.equal(PAGE.split('id="liquidity-turn"').length - 1, 1);
  assert.ok(PAGE.indexOf('data-glance="liquidity"') < at && at < PAGE.indexOf('id="liquidity-visuals"'));
  assert.match(PAGE, /<script src="\/jh-liquidity-turn\.js\?v=\w+" defer><\/script>/);
});

test('the line is drawn whole: every month of the document, newest included, in one of the two colors', () => {
  const s = J.option(DOC, ST, false).series, months = J.monthList(DOC);
  const up = s.find((x) => x.name === 'rising').data, dn = s.find((x) => x.name === 'falling').data;
  const seen = new Set();
  up.concat(dn).forEach((v) => { if (val(v) != null) seen.add(Math.round(val(v) * 100)); });
  const line = DOC.copp_line.filter((v) => v != null);
  for (const v of line) assert.ok(seen.has(Math.round(v * 100)), String(v));
  assert.ok(months.length >= line.length);
  assert.equal(Math.round(line[line.length - 1] * 100), Math.round(DOC.copp * 100));
});

test('no mark, arrow or label over the line', () => {
  for (const view of ['value', 'yoy']) for (const under of ['liq', 'fed', 'spx']) {
    for (const s of J.option(DOC, { view, under, range: 10 }, false).series) {
      assert.ok(!s.markPoint, s.name);
      assert.ok(!(s.endLabel && s.endLabel.show), s.name);
      assert.ok(!(s.label && s.label.show), s.name);
    }
  }
});

test('the turns stand in a list, newest first, each with what US liquidity and the S&P 500 did next', () => {
  const html = J.turnsHTML(DOC);
  assert.equal((html.match(/<tr><td>/g) || []).length, DOC.turns.length);
  assert.match(html, /S&amp;P 500, next 12 months/);
  assert.ok(html.indexOf('Jul 2026') > 0 && html.indexOf('Jul 2026') < html.indexOf('Nov 2025'));
});

test('the reading and the record say what the test found, the three crises included', () => {
  const html = J.html(DOC, ST);
  assert.ok(html.includes('FALLING') && html.includes('-18.30') && html.includes('5.82%'));
  for (const c of ['1998', '2008', 'September 2019', '2020']) assert.ok(J.crisesHTML(DOC).includes(c), c);
  assert.ok(html.includes("hasn't been a dependable early sign") || html.includes('hasn&#39;t been a dependable early sign'));
  assert.match(J.plainHTML(DOC), /carries no weight in Market regime or Final decisions/);
  assert.equal(DOC.weight, 0);
  assert.ok(!/undefined|NaN|null/.test(html));
});

test('GO, the timing icon and the phone app open it', () => {
  const read = (f) => fs.readFileSync(path.join(ROOT, f), 'utf8');
  for (const f of ['jh-chart-bbgo.js', 'jh-tool-cats.js', 'mobile/ui/src/lib/places.js']) assert.ok(read(f).includes('/liquidity.html#liquidity-turn'), f);
});
