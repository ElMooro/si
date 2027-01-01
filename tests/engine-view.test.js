'use strict';
// 2026-12-23 (Khalid: "think very deeply of the best visuals you need to implement to help process its immense data per
// engine"): jh-engine-view.js draws the one visual that answers an engine page's question; jh-ev-*.js hold the views.
const test = require('node:test'), assert = require('node:assert'), fs = require('fs'), path = require('path'), vm = require('vm');
const R = path.join(__dirname, '..'), E = require('../jh-engine-view.js');
const SRC = fs.readFileSync(path.join(R, 'jh-engine-view.js'), 'utf8');
const files = [...SRC.matchAll(/^\s+(\w+): "\/(jh-ev-[\w-]+\.js)\?v=/gm)].map((m) => [m[1], m[2]]);
for (const [, f] of files) vm.runInNewContext(fs.readFileSync(path.join(R, f), 'utf8'), { window: { JHEngineView: E }, console });
const low = (h) => String(h).replace(/data-t="[^"]*"/g, '');

test('every page in the map exists, has a view in the file the map names, and is not a page left to another builder', () => {
  assert.ok(files.length >= 1);
  for (const [page, file] of Object.entries(E.PAGES)) {
    assert.ok(page.startsWith('part-') || fs.existsSync(path.join(R, page)), page + ' exists');
    const f = files.find((x) => x[0] === file); assert.ok(f, file + ' is a listed file');
    assert.ok(fs.readFileSync(path.join(R, f[1]), 'utf8').includes("'" + page + "'"), page + ' is in ' + f[1]);
    assert.ok(E.VIEWS[page] && E.VIEWS[page].docs.length && typeof E.VIEWS[page].view === 'function', page);
  }
  for (const p of ['khalid.html', 'khalidrisk.html', 'index.html', 'chart.html']) assert.ok(!E.PAGES[p] && !E.VIEWS[p], p);
  for (const p of Object.keys(E.VIEWS)) assert.ok(E.PAGES[p], p + ' has a view but is not in the map');
});

test('a view whose documents are missing or empty draws nothing', () => {
  for (const [page, v] of Object.entries(E.VIEWS)) for (const doc of [null, {}]) {
    let out = null; try { out = E.clean(v.view.apply(null, v.docs.map(() => doc).concat([{}]))); } catch (e) { out = null; }
    if (out) for (const p of out.panels) assert.ok(!/NaN|undefined/.test(E.card(p, 0, 600)), page + ' with an empty document');
  }
});

test('the words on the pages are plain: no dashes used as punctuation, no field names', () => {
  for (const [, f] of files) {
    const s = fs.readFileSync(path.join(R, f), 'utf8');
    for (const m of s.matchAll(/(?:read|title|sub|note|label):\s*'([^']*)'/g)) assert.ok(!/[\u2013\u2014]|\w_\w/.test(m[1]), f + ': ' + m[1]);
  }
});

const day = (i) => new Date(Date.UTC(2020, 0, 1) + i * 7 * 864e5).toISOString().slice(0, 10);
test('each chart form draws real numbers and offers them as a table', () => {
  const S = {
    quad: { type: 'quad', x: { label: 'A', ref: 0 }, y: { label: 'B', ref: 0 }, corners: ['a', 'b', 'c', 'd'], good: 'tl', bad: 'br', pts: [{ n: 'AAA', x: 1, y: 2, l: 1 }, { n: 'SPY', spx: true, x: -1, y: 3 }, { n: 'BBB', x: 3, y: -4, l: 2, s: 9 }] },
    rank: { type: 'rank', ringLabel: 'Before', rows: [{ n: 'S&P 500', v: 3, p: 1 }, { n: 'X', v: -2, p: 4 }, { n: 'Y', v: 900 }] },
    matrix: { type: 'matrix', cols: [{ n: '1M' }, { n: '3M' }], rows: [{ n: 'SPY', v: [1, null] }, { n: 'X', v: [-3, 2] }] },
    hist: { type: 'hist', band: true, series: [{ n: 'Rate', p: Array.from({ length: 200 }, (_, i) => [day(i), 2 + Math.sin(i / 9)]) }] },
    dist: { type: 'dist', cuts: [{ v: 1, n: 'cut' }], marks: [{ n: 'AAA', v: 0.5 }], values: Array.from({ length: 300 }, (_, i) => Math.sin(i) * 3) },
    strips: { type: 'strips', rows: [{ n: 'VIX', pos: 40, text: '17.4', p: 20 }, { n: 'HY', pos: 90, text: '3.65%' }] },
    states: { type: 'states', lanes: [{ n: '', s: E.runs([[day(0), 1], [day(9), -1], [day(20), 1]], (v) => v > 0 ? ['On', 'up'] : ['Off', 'dn']) }] },
    events: { type: 'events', now: day(3), events: [{ d: day(1), lane: 'Fed', n: 'Meeting', l: 'FOMC' }, { d: day(5), lane: 'Data', n: 'CPI' }] },
    tree: { type: 'tree', items: [{ n: 'A', s: 60, v: 1 }, { n: 'B', s: 30, v: -1 }, { n: 'C', s: 10, v: 0 }] },
    water: { type: 'water', legs: [{ n: 'Up', v: 5 }, { n: 'Down', v: -2 }] },
    split: { type: 'split', parts: [{ n: 'A', v: 3 }, { n: 'B', v: 7 }] },
    cols: { type: 'cols', cats: ['2026-01', '2026-02'], series: [{ n: 'In', v: [3, 1] }, { n: 'Out', v: [-1, -2] }] },
    funnel: { type: 'funnel', steps: [{ n: 'All', v: 500 }, { n: 'Pass', v: 12 }] },
    map: { type: 'map', label: 'X', f: E.F.pct(0), mid: 0, span: 5, geo: { w: 200, h: 100, paths: { USA: 'M10,10 80,10 80,60 10,60Z', FRA: 'M100,20 150,20 150,60 100,60Z' } }, codes: { i2: { US: 'USA', FR: 'FRA' }, nm: { france: 'FRA' }, names: { USA: 'United States', FRA: 'France' }, dot: {} }, rows: [{ id: 'US', n: 'United States', v: 2 }, { n: 'France', v: -3 }] }
  };
  assert.deepEqual(Object.keys(S).sort(), Object.keys(E.D).sort());
  for (const [k, sp] of Object.entries(S)) {
    const h = E.card(sp, 0, 640); assert.match(h, /<svg/, k); assert.ok(!/NaN|undefined|Infinity/.test(h), k + ' has a broken number');
    sp._tbl = true; const t = E.card(sp, 0, 640); assert.match(t, /<table/, k); assert.ok(!/NaN|undefined/.test(t), k + ' table');
  }
});

test('the S&P 500 is amber and comes first; a year change needs a point a year back', () => {
  assert.equal(E.spxFirst([{ n: 'X' }, { n: 'SPY' }])[0].n, 'SPY');
  assert.match(low(E.D.rank({ rows: [{ n: 'SPY', v: 1 }, { n: 'X', v: 2 }] }, 500)), /#f0a92c/);
  const ya = E.yearAgo(Array.from({ length: 60 }, (_, i) => [day(i), i]));
  assert.equal(ya[10], null); assert.equal(ya[55], 3);
});

test('an old document says its age', () => {
  const now = Date.UTC(2026, 11, 23), h = E.headHtml({ read: 'x', asOf: '2026-11-01' }, now);
  assert.match(h, /old/); assert.match(h, /52 days old/); assert.ok(!/days old/.test(E.headHtml({ read: 'x', asOf: '2026-12-22' }, now)));
});
