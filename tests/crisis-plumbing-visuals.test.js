'use strict';
// Crisis Plumbing Research visuals (Khalid, Dec 16 2026: "add visuals to help digest the data easier").
// The fixture is built by the engine's own pure logic from made-up test inputs (see the engine's tests/run_tests.py).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const V = require('../jh-crisis-plumbing-visuals.js');
const doc = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/crisis-plumbing-visuals/doc.json'), 'utf8'));

test('status, lists, heat map, breadth, spreads and explorer all render from the document', () => {
  const html = V.render(doc);
  assert.match(html, /WHERE THINGS STAND/);
  assert.ok(html.includes(doc.read.words.replace(/&/g, '&amp;')));
  for (const b of ['High', 'Elevated', 'Watch', 'Normal', 'Calm']) assert.ok(html.includes('<span>' + b + '</span>'));
  assert.match(html, /Stress heat map, every month since 1996/);
  assert.match(html, /id="cpv-heat-c"/);
  assert.match(html, /How many measures are stressed at once, since 1996/);
  assert.match(html, /data-cpv-mode="sp:yoy"/);
  assert.match(html, /<select id="cpv-pick">/);
  assert.match(html, /Plumbing gauges/);
  assert.match(html, /href="\/repo.html"/);
  assert.match(html, /it is not a forecast/);
});

test('the most stressed measure is listed first and every option names its rank or says context', () => {
  const html = V.render(doc);
  const first = doc.now[0];
  const i = html.indexOf('Most stressed now');
  assert.ok(i > 0 && html.indexOf(first.name.replace(/&/g, '&amp;'), i) > i);
  const opts = html.match(/<option [^>]*>[^<]*<\/option>/g);
  assert.ok(opts.length === doc.series.length);
  assert.ok(opts.every(o => / · rank \d+| · context/.test(o)));
  assert.ok(opts[0].includes(doc.now.find(x => doc.series.some(s => s.id === x.id)).id));
});

test('charts break on empty months instead of drawing through them, and draw recession bands', () => {
  const svg = V.chart(['2000-01', '2000-02', '2000-03', '2000-04', '2000-05'], [1, 2, null, 4, 5], {rec: [['2000-02', '2000-03']]});
  const d = svg.match(/<path d="([^"]+)"/)[1];
  assert.strictEqual((d.match(/M/g) || []).length, 2);
  assert.match(svg, /opacity="\.08"/);
  assert.match(V.chart(['2000-01'], [1], {}), /Not enough history/);
});

test('bands and month arithmetic match the engine', () => {
  assert.deepStrictEqual([99, 92, 80, 60, 10, null].map(V.band), ['high', 'elevated', 'watch', 'normal', 'calm', null]);
  assert.strictEqual(V.shift('2026-01', -1), '2025-12');
  assert.strictEqual(V.shift('2025-12', 13), '2027-01');
});

test('a missing or wrong document says so and leaves the measurements alone', () => {
  assert.match(V.render(null), /Visuals are not available right now/);
  assert.match(V.render({contract: 'other'}), /not available/);
});

test('crisis page loads the visuals module, goes black, and keeps the honest rules', () => {
  const page = fs.readFileSync(path.join(__dirname, '../crisis.html'), 'utf8');
  assert.match(page, /--bg:#000/);
  assert.match(page, /\/jh-crisis-plumbing-visuals\.js/);
  assert.ok(page.indexOf('/jh-plumbing-research.js') < page.indexOf('/jh-crisis-plumbing-visuals.js'));
  assert.match(page, /\.pr-aged\{/);
  const src = fs.readFileSync(path.join(__dirname, '../jh-crisis-plumbing-visuals.js'), 'utf8');
  assert.doesNotMatch(src, /Math\.random|synthetic|demo data/i);
  assert.match(src, /\/data\/crisis-plumbing-visuals\.json/);
});
