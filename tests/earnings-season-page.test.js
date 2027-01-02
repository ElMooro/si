'use strict';
// earnings-season.html + jh-earnings-season.js, driven in a small fake page with a fixture built by the engine's own pure
// logic (tests/fixtures/earnings-season/make_fixture.py, made-up seeded data). Checks every section draws, the S&P 500 is
// the first row of the sector and company tables, companies come largest first and the history goes back to 1996.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'earnings-season.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-earnings-season.js'), 'utf8');
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'earnings-season', 'doc.json.gz'))).toString('utf8'));
const IDS = ['es-status', 'es-season', 'es-tiles', 'es-card', 'es-card-note', 'es-hkey', 'es-hist', 'es-hist-note', 'es-skey', 'es-sectors',
  'es-cfilt', 'es-csector', 'es-cq', 'es-companies', 'es-cmore', 'es-cnote', 'es-coming', 'es-streaks', 'es-years', 'es-method'];

function el(id) {
  let html = '';
  return {
    id, style: {}, textContent: '', value: '', clientWidth: 900, clientHeight: 320, onclick: null, onchange: null, oninput: null, parentNode: null,
    get innerHTML() { return html; }, set innerHTML(v) { html = String(v); },
    querySelectorAll() { return []; }, querySelector() { return null; },
    addEventListener() {}, getAttribute() { return null; }, setAttribute() {}, classList: { add() {}, remove() {}, toggle() {} },
  };
}
function target(attrs, parent) { return { getAttribute: (k) => (k in attrs ? attrs[k] : null), parentNode: parent }; }

async function render(doc) {
  const els = {};
  const document = {
    readyState: 'complete',
    getElementById(id) { if (!els[id] && IDS.includes(id)) els[id] = el(id); return els[id] || null; },
    addEventListener() {},
  };
  const fetch = () => Promise.resolve({ ok: true, json: () => Promise.resolve(doc || DOC) });
  const window = { addEventListener() {}, innerWidth: 1400, innerHeight: 900 };
  const ctx = { window, document, fetch, location: { hash: '' }, setTimeout, clearTimeout, Date, Math, JSON, console, encodeURIComponent, decodeURIComponent, isFinite };
  vm.createContext(ctx);
  vm.runInContext(JS, ctx);
  for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
  return { els, api: window.JHEarningsSeason };
}
const click = (e, attrs) => e.onclick({ target: target(attrs, e) });
const rowsOf = (html) => [...html.matchAll(/<tr[^>]*data-t="([^"]+)"/g)].map((m) => m[1]);

test('the page carries every section and loads its script, on a black page the design kit leaves alone', () => {
  for (const id of IDS) assert.ok(PAGE.includes('id="' + id + '"'), id);
  for (const s of ['s-card', 's-history', 's-sectors', 's-companies', 's-coming', 's-streaks', 's-years', 's-method']) assert.ok(PAGE.includes('id="' + s + '"'), s);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/);
  assert.match(PAGE, /--bg:#000/);
  assert.ok(PAGE.includes('/jh-earnings-season.js?v='));
  assert.match(PAGE, /name="viewport"/);
});

test('every section draws from the fixture, with the scorecard read against its own history', async () => {
  const { els, api } = await render();
  assert.equal(api.version, '1.0.0');
  assert.match(els['es-status'].innerHTML, /S&amp;P 500 companies reported/);
  for (const id of ['es-season', 'es-tiles', 'es-card', 'es-hist', 'es-sectors', 'es-companies', 'es-coming', 'es-streaks', 'es-years', 'es-method']) {
    assert.ok(els[id].innerHTML.length > 150, id + ' draws');
  }
  for (const w of ['Beat on earnings', 'Beat on revenue', 'Revenue growth on a year', 'Earnings surprise']) assert.ok(els['es-tiles'].innerHTML.includes(w), w);
  for (const w of ['A year earlier', '5-year average', '10-year average']) assert.ok(els['es-card'].innerHTML.includes(w), w);
  assert.match(els['es-hist'].innerHTML, /<svg/);
  assert.doesNotMatch(Object.values(els).map((e) => e.innerHTML).join(''), /NaN|undefined/);
});

test('the S&P 500 row comes first in the sector heat map and the company table, then companies largest first', async () => {
  const { els } = await render();
  const sec = els['es-sectors'].innerHTML;
  assert.ok(sec.indexOf('class="bench"') > -1 && sec.indexOf('class="bench"') < sec.indexOf('data-sec="Technology"'));
  const co = els['es-companies'].innerHTML;
  assert.ok(co.indexOf('class="bench"') > -1 && co.indexOf('class="bench"') < co.indexOf('data-t="T00"'));
  const rows = rowsOf(co), rank = Object.fromEntries(DOC.companies.map((c) => [c.t, c.rank]));
  assert.equal(rows[0], 'T00');
  for (let i = 1; i < rows.length; i++) assert.ok(rank[rows[i - 1]] < rank[rows[i]], 'largest first');
});

test('history reaches back to 1996 with a change-on-a-year view and a year table', async () => {
  const { els, api } = await render();
  assert.match(els['es-years'].innerHTML, />1996</);
  assert.ok(DOC.seasons[0].key <= '1996Q1');
  click(els['es-hkey'], { 'data-yoy': '1' });
  assert.equal(api.state.yoy, true);
  assert.match(els['es-hist'].innerHTML, /<svg/);
  click(els['es-hkey'], { 'data-k': 'rev_growth' });
  assert.equal(api.state.chart, 'rev_growth');
});

test('season chips, filters and search change what the tables show', async () => {
  const { els, api } = await render();
  const first = rowsOf(els['es-companies'].innerHTML).length;
  click(els['es-cfilt'], { 'data-f': 'miss' });
  const miss = rowsOf(els['es-companies'].innerHTML).length;
  assert.ok(miss > 0 && miss < first, 'misses only');
  click(els['es-cfilt'], { 'data-f': 'all' });
  els['es-cq'].value = 'T07';
  els['es-cq'].oninput();
  assert.deepEqual(rowsOf(els['es-companies'].innerHTML), ['T07']);
  els['es-cq'].value = '';
  els['es-cq'].oninput();
  click(els['es-season'], { 'data-k': DOC.now.key });
  assert.equal(api.state.season, DOC.now.key);
  assert.match(els['es-status'].innerHTML, new RegExp(DOC.now.label));
});

test('coming reports list the S&P 500 names due in the next three weeks, largest first', async () => {
  const { els } = await render();
  assert.ok(DOC.coming.length > 0);
  for (const d of DOC.coming) assert.ok(els['es-coming'].innerHTML.includes(d.names[0]));
});

test('a missing document says so in plain words', async () => {
  const { els } = await render({});
  assert.match(els['es-status'].textContent, /could not be read/);
});
