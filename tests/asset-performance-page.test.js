'use strict';
// asset-performance.html + jh-asset-performance.js, driven in a small fake page with a fixture built by the engine's own
// pure logic (tests/fixtures/asset-performance/make_fixture.py). Checks every section draws, the S&P 500 is the first row
// of every list and leaders come next.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'asset-performance.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-asset-performance.js'), 'utf8');
const FX = path.join(__dirname, 'fixtures', 'asset-performance');
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(FX, 'doc.json.gz'))).toString('utf8'));
const HIST = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(FX, 'history.json.gz'))).toString('utf8'));
const IDS = ['ap-status', 'ap-win', 'ap-win2', 'ap-win3', 'ap-grp', 'ap-grp2', 'ap-grp3', 'ap-strip', 'ap-grid', 'ap-grid-note', 'ap-maps',
  'ap-leaders', 'ap-lead-note', 'ap-days', 'ap-years', 'ap-ymode', 'ap-yoy-sel', 'ap-yoy', 'ap-method', 'ap-tip'];

function el(id) {
  let html = '';
  const e = {
    id, style: {}, textContent: '', value: '', clientWidth: 900, clientHeight: 320, onclick: null, onchange: null,
    get innerHTML() { return html; }, set innerHTML(v) { html = String(v); },
    get options() { return { length: (html.match(/<option/g) || []).length }; },
    querySelectorAll() { return []; }, querySelector() { return el('q'); },
    addEventListener() {}, getAttribute() { return null; }, setAttribute() {}, classList: { add() {}, remove() {}, toggle() {} },
  };
  return e;
}

async function render(hash) {
  const els = {};
  const document = {
    readyState: 'complete',
    getElementById(id) { if (!els[id] && (IDS.includes(id) || /^map-/.test(id))) els[id] = el(id); return els[id] || null; },
    addEventListener() {},
  };
  const fetch = (url) => Promise.resolve({ ok: true, json: () => Promise.resolve(/history/.test(url) ? HIST : DOC) });
  const window = { addEventListener() {}, innerWidth: 1400, innerHeight: 900 };
  const ctx = { window, document, fetch, location: { hash: hash || '' }, setTimeout, clearTimeout, Date, Math, JSON, console, encodeURIComponent, decodeURIComponent, isFinite };
  vm.createContext(ctx);
  vm.runInContext(JS, ctx);
  for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
  return { els, api: window.JHAssetPerformance };
}
const rowsOf = (html) => [...html.matchAll(/<tr[^>]*data-s="([^"]+)"/g)].map((m) => m[1]);

test('the page carries every section and loads its script, on a black page the design kit leaves alone', () => {
  for (const id of IDS) assert.ok(PAGE.includes('id="' + id + '"'), id);
  for (const s of ['s-grid', 's-maps', 's-lead', 's-days', 's-years', 's-yoy', 's-method']) assert.ok(PAGE.includes('id="' + s + '"'), s);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/);
  assert.match(PAGE, /--bg:#000/);
  assert.ok(PAGE.includes('/jh-asset-performance.js?v='));
  assert.match(PAGE, /name="viewport"/);
});

test('every section draws from the fixture without errors', async () => {
  const { els, api } = await render();
  assert.equal(api.version, '1.0.0');
  assert.match(els['ap-status'].textContent, /Closes to .* assets/);
  for (const id of ['ap-strip', 'ap-grid', 'ap-maps', 'ap-leaders', 'ap-days', 'ap-years', 'ap-yoy', 'ap-method']) assert.ok(els[id].innerHTML.length > 200, id);
  for (const w of ['Day', 'Week', 'Month', 'Quarter', 'Half year', 'Year']) assert.ok(els['ap-win'].innerHTML.includes('>' + w + '<'), w);
});

test('the S&P 500 is the first row of every table, leaders next', async () => {
  const { els } = await render();
  for (const id of ['ap-grid', 'ap-days', 'ap-years']) {
    const r = rowsOf(els[id].innerHTML);
    assert.equal(r[0], '^GSPC', id);
    assert.equal(r.filter((s) => s === '^GSPC').length, 1, id + ' lists the S&P 500 once');
  }
  const grid = els['ap-grid'].innerHTML, by = Object.fromEntries(DOC.assets.map((a) => [a.s, a]));
  const order = rowsOf(grid).slice(1).filter((s) => !by[s].stale).map((s) => by[s].r.d);
  for (let i = 1; i < order.length; i++) assert.ok(order[i - 1] >= order[i], 'day leaders first');
  assert.ok(els['ap-strip'].innerHTML.indexOf('^GSPC') < els['ap-strip'].innerHTML.indexOf('GCUSD'));
  const lead = els['ap-leaders'].innerHTML;
  assert.ok(lead.indexOf('ap-lrow bench') < lead.indexOf('<em>1</em>'));
});

test('there is a heat map per group: top stocks, ETFs, crypto, metals and the rest, each headed by the S&P 500', async () => {
  const { els } = await render();
  const maps = els['ap-maps'].innerHTML;
  for (const g of ['stocks', 'etfs', 'crypto', 'metals', 'commod', 'world', 'sectors', 'bonds', 'fx']) {
    assert.ok(maps.includes('data-g="' + g + '"'), g);
    assert.ok(els['map-' + g] && /ap-tile/.test(els['map-' + g].innerHTML), g + ' tiles');
  }
  assert.equal((maps.match(/S&amp;P 500 [+\-—]/g) || []).length >= 9, true);
  // tiles of a sized map stay inside the box
  for (const m of els['map-stocks'].innerHTML.matchAll(/left:([\d.]+)px;top:([\d.]+)px;width:([\d.]+)px;height:([\d.]+)px/g)) {
    assert.ok(+m[1] + +m[3] <= 900.5 && +m[2] + +m[4] <= 320.5);
  }
});

test('years go back to 1996, and the year-over-year view reads the S&P 500 first and follows #a=', async () => {
  const { els, api } = await render();
  assert.match(els['ap-years'].innerHTML, />1996</);
  assert.match(els['ap-yoy'].innerHTML, /<svg/);
  assert.equal(api.state.yoy, '^GSPC');
  assert.ok(els['ap-yoy-sel'].innerHTML.indexOf('^GSPC') < els['ap-yoy-sel'].innerHTML.indexOf('GCUSD'));
  const b = await render('#a=GCUSD');
  assert.equal(b.api.state.yoy, 'GCUSD');
});
