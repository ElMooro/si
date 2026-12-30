'use strict';
// market-cycle.html + jh-market-cycle.js in a small fake page, on a document the engine made from made-up closes.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'market-cycle.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-market-cycle.js'), 'utf8');
const { doc: DOC, one: ONE } = JSON.parse(fs.readFileSync(path.join(R, 'tests/fixtures/market-cycle/doc.json'), 'utf8'));

function el(id, width) { let html = ''; const a = {}; return { id, textContent: '', value: '', hidden: false, style: {}, onclick: null, onchange: null, clientWidth: width, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); }, getAttribute(k) { return a[k] || null; }, setAttribute(k, v) { a[k] = String(v); }, scrollIntoView() { this.seen = 1; } }; }
async function render(width, { change, status, hash } = {}) {
  const els = {}, doc = JSON.parse(JSON.stringify(DOC)), asked = [];
  if (change) change(doc);
  const document = { readyState: 'complete', documentElement: el('html', width), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id, width); return els[id] || null; }, addEventListener() {} };
  const window = { addEventListener() {}, innerWidth: width, innerHeight: 900, console: { error() {} } };
  const fetch = (u) => { asked.push(u); const m = /\/a\/(\w+)\.json/.exec(u); return Promise.resolve({ ok: !status, status: status || 200, json: () => Promise.resolve(m ? Object.assign({}, ONE, { id: m[1] }) : doc) }); };
  const ctx = { window, document, location: { hash: hash || '' }, Date, Math, JSON, console, isFinite, setTimeout, clearTimeout, fetch };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 30; i++) await new Promise((r) => setImmediate(r));
  return { els, window, document, asked };
}
const count = (s, re) => (s.match(re) || []).length;
const press = (el, k, attr) => el.onclick({ target: { closest: (s) => (s === '[' + (attr || 'data-k') + ']' ? { getAttribute: () => k } : null) } });

test('the page holds every element the script fills, stays black and keeps its own order', () => {
  for (const m of JS.matchAll(/(?:\$|chips|box)\('([a-z0-9-]+)'/g)) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /<body data-jh-no-view="1">/);
  assert.match(PAGE, /data-jh-own-order="1"/);
  assert.match(PAGE, /jh-reskin-skip/);
  assert.match(PAGE, /html,body\{background:#000!important\}/);
});

for (const width of [1400, 340]) {
  test('every part draws at ' + width + ' pixels, with no hole in the numbers', async () => {
    const { els, window, document } = await render(width);
    assert.deepEqual([...(window.__mcErr || [])], []);
    assert.equal(document.documentElement.getAttribute('data-mc-ready'), '1');
    assert.equal(document.documentElement.getAttribute('data-mc-one'), 'SPX');
    for (const k of Object.keys(els)) assert.doesNotMatch(els[k].innerHTML + els[k].textContent, /NaN|undefined|Infinity|\[object|null/, k);
    assert.equal(count(els['mc-ahead'].innerHTML, /<g data-id/g), DOC.rows.length);
    assert.equal(count(els['mc-board'].innerHTML, /<tr class="pick/g), DOC.rows.length);
    assert.equal(count(els['mc-cycles'].innerHTML, /<tr/g) - 1, DOC.rows[0].ph.length);
    assert.equal(count(els['mc-lens'].innerHTML, /<circle/g), DOC.rows[0].ph.length - 1);
    for (const k of ['mc-map', 'mc-share', 'mc-price', 'mc-yoy', 'mc-age', 'mc-cal', 'mc-said']) assert.ok(els[k].innerHTML.length > 800, k);
  });
}

test('the S&P 500 comes first in every list, then leaders by their year', async () => {
  const { els } = await render(1400);
  for (const k of ['mc-board', 'mc-maybe', 'mc-follow', 'mc-tests']) assert.match(els[k].innerHTML, /<tbody><tr class="(?:pick )?bench"[^>]*><th class="l">S&amp;P 500/, k);
  const ids = [...els['mc-board'].innerHTML.matchAll(/data-id="(\w+)"/g)].map((m) => m[1]), yr = ids.slice(1).map((i) => DOC.rows.find((x) => x.id === i).chg[3]);
  assert.deepEqual(yr, yr.slice().sort((a, b) => b - a));
});

test('time left is said as a range with its record, a turn that may already be in gets no count of days', async () => {
  const { els, window } = await render(1400);
  assert.match(els['mc-now'].innerHTML, /That is a range, not a date/);
  assert.match(els['mc-test-words'].textContent, /age tells almost nothing/);
  const f = window.JHMarketCycle;
  assert.equal(f.left({ q: [0, 0, 0, 0, 300] }), 'probably over already');
  assert.equal(f.left({ q: [0, 0, 6, 400, 900] }), 'maybe over already, else up to 13 months');
  assert.equal(f.left({ q: [0, 16, 446, 1181, 2153] }), '16 days to 3.2 years');
  assert.equal(f.dur(1), '1 day');
  const flat = await render(1400, { change: (d) => { d.rows[0].q = [0, 0, 0, 0, 90]; d.rows[0].longer = 0; d.rows[0].left = []; } });
  assert.match(flat.els['mc-now'].innerHTML, /Most moves this large ended the cycle/);
  assert.match(flat.els['mc-board'].innerHTML, /probably over/);
});

test('possible turns stand apart from confirmed ones, and confirmed ones come newest first', async () => {
  const { els } = await render(1400);
  assert.match(els['mc-maybe'].innerHTML, /top\?|bottom\?/);
  assert.doesNotMatch(els['mc-turns'].innerHTML, /top\?|bottom\?/);
  press(els['mc-turnf'], '1'); assert.doesNotMatch(els['mc-turns'].innerHTML, /▼ top/);
  press(els['mc-turnf'], 'SPX'); assert.equal(count(els['mc-turns'].innerHTML, /<tr class="pick bench"/g), DOC.rows[0].ph.length);
});

test('chips change the view, a market opens its own document, a link opens it straight', async () => {
  const { els, asked, document } = await render(1400);
  for (const [id, k, look] of [['mc-grp', 'Bonds', 'mc-ahead'], ['mc-ord', 'old', 'mc-ahead'], ['mc-mapr', '1996', 'mc-map'], ['mc-sharev', 'yoy', 'mc-share'], ['mc-oner', '2020', 'mc-price'], ['mc-agek', 'bear', 'mc-age'], ['mc-followp', '0', 'mc-follow']]) {
    const was = els[look].innerHTML; press(els[id], k); assert.notEqual(els[look].innerHTML, was, id);
  }
  press(els['mc-board'], 'GOLD', 'data-id');
  for (let i = 0; i < 10; i++) await new Promise((r) => setImmediate(r));
  assert.equal(document.documentElement.getAttribute('data-mc-one'), 'GOLD');
  assert.ok(asked.includes('/data/market-cycle/a/GOLD.json') && els['s-one'].seen);
  assert.match(els['mc-one-sub'].textContent, /^Gold/);
  assert.equal((await render(1400, { hash: '#m=BTC' })).document.documentElement.getAttribute('data-mc-one'), 'BTC');
});

test('a missing document is said', async () => {
  const { els } = await render(1400, { status: 503 });
  assert.match(els['mc-status'].textContent, /could not be read \(HTTP 503\)/);
});
