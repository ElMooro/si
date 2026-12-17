'use strict';
// opportunity-finder.html + jh-opportunity-finder.js, driven in a small fake page with a fixture made by running the
// engine on random-walk prices (tests/fixtures/opportunity-finder/make_fixture.py). Checks every section draws, the
// S&P 500 is the first row, misses are listed, years carry a change-on-a-year view and #a= opens an asset.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'opportunity-finder.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-opportunity-finder.js'), 'utf8');
const FX = path.join(__dirname, 'fixtures', 'opportunity-finder');
const gz = (n) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(FX, n))).toString('utf8'));
const DOC = gz('doc.json.gz'), HIST = gz('history.json.gz'), ASSET = gz('asset-GSPC.json.gz');
const IDS = ['of-status', 'of-read', 'of-tiles', 'of-filter', 'of-group', 'of-now', 'of-now-note', 'of-edge', 'of-methods',
  'of-methods-note', 'of-ymode', 'of-years', 'of-mpick', 'of-misses', 'of-bview', 'of-breadth', 'of-breadth-note', 'of-cal',
  'of-ml', 'of-ml-note', 'of-options', 'of-options-note', 'of-asset-sel', 'of-asset', 'of-asset-note', 'of-asset-years',
  'of-method', 'of-tip', 's-asset'];

function el(id) {
  let html = '';
  const attrs = {};
  return {
    id, style: {}, textContent: '', value: '', onclick: null, onchange: null,
    get innerHTML() { return html; }, set innerHTML(v) { html = String(v); },
    querySelectorAll() { return []; }, querySelector() { return null; }, scrollIntoView() {},
    addEventListener() {}, getAttribute(k) { return attrs[k] || null; }, setAttribute(k, v) { attrs[k] = String(v); },
    classList: { add() {}, remove() {}, toggle() {} },
  };
}

async function render(hash) {
  const els = {};
  const document = {
    readyState: 'complete',
    getElementById(id) { if (!els[id] && IDS.includes(id)) els[id] = el(id); return els[id] || null; },
    addEventListener() {},
  };
  const asked = [];
  const fetch = (url) => {
    asked.push(url);
    const body = /\/a\//.test(url) ? ASSET : /history/.test(url) ? HIST : DOC;
    return Promise.resolve({ ok: true, status: 200, json: () => Promise.resolve(body) });
  };
  const window = { addEventListener() {}, history: { replaceState() {} } };
  const ctx = { window, document, fetch, location: { hash: hash || '' }, setTimeout, clearTimeout, Date, Math, JSON, console,
    encodeURIComponent, decodeURIComponent, isFinite, String, Number, Object };
  vm.createContext(ctx);
  vm.runInContext(JS, ctx);
  for (let i = 0; i < 30; i++) await new Promise((r) => setImmediate(r));
  return { els, api: window.JHOpportunityFinder, asked };
}
const rowsOf = (html) => [...html.matchAll(/<tr[^>]*data-s="([^"]+)"/g)].map((m) => m[1]);

test('the page carries every section, loads its script and stays black', () => {
  for (const id of IDS) assert.ok(PAGE.includes('id="' + id + '"'), id);
  for (const s of ['s-now', 's-methods', 's-years', 's-misses', 's-breadth', 's-ml', 's-options', 's-asset', 's-method']) assert.ok(PAGE.includes('id="' + s + '"'), s);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/);
  assert.match(PAGE, /html,body\{background:#000!important\}/);
  assert.match(PAGE, /<script src="\/jh-opportunity-finder\.js\?v=/);
  assert.match(PAGE, /name="jh-primary-engine" content="justhodl-opportunity-finder"/);
});

test('every section draws from the engine document, S&P 500 first', async () => {
  const { els } = await render('');
  assert.match(els['of-status'].textContent, /Engine 1\.0\.0/);
  assert.match(els['of-read'].innerHTML, /S&P 500/);
  assert.ok((els['of-tiles'].innerHTML.match(/of-tile/g) || []).length >= 5);
  const now = rowsOf(els['of-now'].innerHTML);
  assert.equal(now[0], '^GSPC');
  assert.equal(now.length, DOC.rows.length);
  assert.match(els['of-now'].innerHTML, /class="bench"/);
  assert.match(els['of-methods'].innerHTML, /Proven/);
  assert.ok((els['of-methods'].innerHTML.match(/data-m=/g) || []).length === DOC.methods.length);
  assert.match(els['of-edge'].innerHTML, /<rect/);
  assert.match(els['of-years'].innerHTML, /<th>1996<\/th>|<th>199[6-9]<\/th>/);
  assert.match(els['of-ymode'].innerHTML, /Change on a year/);
  assert.match(els['of-misses'].innerHTML, /Misses/);
  assert.match(els['of-breadth'].innerHTML, /<polyline/);
  assert.match(els['of-bview'].innerHTML, /Change on a year/);
  assert.match(els['of-ml'].innerHTML, /AUC/);
  assert.match(els['of-options'].innerHTML, /Cheap months/);
  assert.match(els['of-asset'].innerHTML, /<polyline/);
  assert.match(els['of-method'].innerHTML, /signals\.json/);
});

test('the misses list holds losing bets of the picked method', async () => {
  const { els } = await render('');
  const m = DOC.methods.find((x) => x.id === DOC.passed[0]) || DOC.methods[0];
  const losers = (m.last || []).filter((b) => b.r <= 0).length;
  const shown = (els['of-misses'].innerHTML.split('Hits')[0].match(/class="of-row"/g) || []).length;
  assert.equal(shown, losers);
});

test('#a= opens that asset and asks for its record', async () => {
  const { asked, els } = await render('#a=%5EGSPC');
  assert.ok(asked.some((u) => /opportunity-finder\/a\/%5EGSPC\.json/.test(u)));
  assert.match(els['of-asset-note'].innerHTML, /month-ends since/);
});
