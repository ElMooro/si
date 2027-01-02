'use strict';
// flow-dates.html + jh-flow-dates.js in a small fake page, with a thinned copy of a document the engine wrote.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'flow-dates.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-flow-dates.js'), 'utf8');
const DOC = JSON.parse(fs.readFileSync(path.join(R, 'tests/fixtures/flow-dates/doc.json'), 'utf8'));

function el(id, width) { let html = ''; const a = {}; return { id, textContent: '', hidden: false, style: {}, onclick: null, clientWidth: width, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); }, getAttribute(k) { return a[k] || null; }, setAttribute(k, v) { a[k] = String(v); }, scrollIntoView() { this.seen = 1; } }; }
async function render(width, change, status) {
  const els = {}, doc = JSON.parse(JSON.stringify(DOC));
  if (change) change(doc);
  const document = { readyState: 'complete', documentElement: el('html', width), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id, width); return els[id] || null; }, addEventListener() {} };
  const window = { addEventListener() {}, innerWidth: width, innerHeight: 900, console: { error() {} } };
  const ctx = { window, document, location: { hash: '' }, Date, Math, JSON, console, isFinite, setTimeout, clearTimeout, fetch: () => Promise.resolve({ ok: !status, status: status || 200, json: () => Promise.resolve(doc) }) };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
  return { els, window, document };
}
const count = (s, re) => (s.match(re) || []).length;

test('the page holds every element the script fills, stays black and keeps its own order', () => {
  for (const m of JS.matchAll(/(?:\$|chips|box|bars)\('([a-z0-9-]+)'/g)) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /<body data-jh-no-view="1">/);
  assert.match(PAGE, /data-jh-own-order="1"/);
  assert.match(PAGE, /jh-reskin-skip/);
  assert.match(PAGE, /html,body\{background:#000!important\}/);
});

for (const width of [1200, 340]) {
  test('every part draws at ' + width + ' pixels, with no hole in the numbers', async () => {
    const { els, window, document } = await render(width);
    assert.deepEqual([...(window.__fdErr || [])], []);
    assert.equal(document.documentElement.getAttribute('data-fd-ready'), '1');
    for (const k of Object.keys(els)) assert.doesNotMatch(els[k].innerHTML + els[k].textContent, /NaN|undefined|Infinity|\[object|null/, k);
    assert.match(els['fd-now'].innerHTML, /Dec 31/);
    assert.equal(count(els['fd-line'].innerHTML, /<circle/g), DOC.events.length);
    assert.equal(count(els['fd-scat'].innerHTML, /<circle/g), DOC.record.gap.months.filter((m) => m[0] >= '1996').length);
    assert.ok(count(els['fd-exp'].innerHTML, /<g /g) === DOC.expiries.rows.length && count(els['fd-map'].innerHTML, /<g /g) > 5);
    assert.ok(els['fd-hedge'].innerHTML.includes('stroke-width="2.5"') && els['fd-fund'].innerHTML.length > 500);
  });
}

test('estimates are marked, the S&P 500 comes first and sizes published by others carry their date and link', async () => {
  const { els } = await render(1200);
  assert.match(els['fd-events'].innerHTML, /\(estimate\)/);
  assert.match(els['fd-mkt'].innerHTML, /^<button[^>]*data-k="S">S&amp;P 500/);
  assert.match(els['fd-who-t'].innerHTML, /Goldman Sachs model[\s\S]*published Dec 18, 2026[\s\S]*https:\/\//);
  assert.match(els['fd-pathk'].innerHTML, /Quarter-ends/);
});

test('a chip changes the view, a bar opens its strikes, a missing file is said', async () => {
  const { els } = await render(1200);
  const press = (id, k, attr) => els[id].onclick({ target: { closest: (s) => (s === '[' + (attr || 'data-k') + ']' ? { getAttribute: () => k } : null) } });
  const before = els['fd-gaps'].innerHTML; press('fd-gapv', 'yoy'); assert.notEqual(els['fd-gaps'].innerHTML, before);
  press('fd-testf', 'spx'); assert.equal(count(els['fd-tests'].innerHTML, /class="bench"/g), DOC.record.table.filter((x) => x.id === 'SPX').length);
  press('fd-planv', 'yoy'); assert.match(els['fd-plans'].innerHTML, /a year before/);
  const d = Object.keys(DOC.expiries.maps).sort()[1]; press('fd-exp', d, 'data-d'); assert.match(els['fd-map-d'].innerHTML, new RegExp('class="fd-chip on"[^>]*data-k="' + d + '"'));
  const bad = await render(1200, null, 503); assert.match(bad.els['fd-status'].textContent, /could not be read \(HTTP 503\)/);
});

test('a quarter without the hedge, the quarter reading or outside figures still draws', async () => {
  const { window } = await render(1200, (d) => { d.collar.now = null; delete d.now.reading.quarter; d.now.outside = []; d.events.forEach((e) => { e.outside = []; }); d.expiries.dealers = null; });
  assert.deepEqual([...(window.__fdErr || [])], []);
});
