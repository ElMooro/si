'use strict';
// investor-styles.html + jh-investor-styles.js in a small fake page, on a document the engine's own tests made from invented companies.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'investor-styles.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-investor-styles.js'), 'utf8');
const FIX = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures/investor-styles/page.json.gz'))));

function el(id) { let html = ''; const a = {}; return { id, textContent: '', hidden: false, style: {}, clientWidth: 1200, clientHeight: 340, scrollIntoView() {}, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); }, setAttribute(k, v) { a[k] = String(v); }, getAttribute(k) { return a[k] == null ? null : a[k]; } }; }
async function render(change, hash) {
  const els = {}, f = JSON.parse(JSON.stringify(FIX));
  if (change) change(f);
  const files = { '/data/investor-styles.json': f.doc, '/data/investor-styles/record.json': f.record, '/data/investor-styles/trades.json': f.trades };
  const document = { readyState: 'complete', documentElement: el('html'), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id); return els[id] || null; }, addEventListener() {} };
  const window = { addEventListener() {}, innerWidth: 1200, innerHeight: 900 };
  const ctx = { window, document, location: { hash: hash || '' }, Math, JSON, console, isFinite, encodeURIComponent, setTimeout, clearTimeout, fetch: (u) => Promise.resolve({ ok: !!files[u], status: files[u] ? 200 : 404, json: () => Promise.resolve(files[u]) }) };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 30; i++) await new Promise((r) => setImmediate(r));
  assert.equal(document.documentElement.getAttribute('data-is-ready'), '1', els['is-status'] && els['is-status'].textContent);
  return { els, api: window.JHInvestorStyles, f };
}
const count = (s, re) => (s.match(re) || []).length;

test('the page holds every element the script fills, stays black and keeps its own order', () => {
  for (const m of JS.matchAll(/(?:\$|chips)\('([a-z0-9-]+)'/g)) assert.ok(m[1] === 'is-cross' || PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /<html[^>]*data-jh-no-design/);
  assert.match(PAGE, /html,body\{background:#000!important\}/);
  assert.match(PAGE, /data-jh-own-order/);
  assert.ok(!/<body[^>]*data-jh-no-view/.test(PAGE));  // since Jan 1, 2027 the page opens on gain against fall (jh-ev-tools.js)
  assert.match(PAGE, /none of them has any part in this page/);
});

test('the S&P 500 is first in every list and all thirteen styles are there', async () => {
  const { els } = await render();
  for (const id of ['is-sum', 'is-score', 'is-years', 'is-crises', 'is-track']) {
    const first = els[id].innerHTML.split('<tbody>')[1].split('</tr>')[0];
    assert.match(first, /S&amp;P 500/, id);
  }
  assert.equal(count(els['is-sum'].innerHTML, /<tr data-s=/g), 13);
  assert.equal(count(els['is-mix'].innerHTML, /class="r/g), 15);
  assert.match(els['is-mix'].innerHTML.split('data-s=')[0], /S&amp;P 500/);
});

test('every holding says why, what makes it sell, what would prove it wrong and where the rule comes from', async () => {
  const { els, api, f } = await render();
  for (const id of f.doc.order) {
    api.choose(id);
    const h = els['is-one'].innerHTML, n = f.doc.styles[id].holdings.length;
    assert.equal(count(h, /<details class="is-h"/g), n > 12 ? 10 : n, id);
    for (const w of ['Why it was', 'What makes it sell', 'What would prove it wrong', 'Rule from:']) assert.equal(count(h, new RegExp(w, 'g')), n > 12 ? 10 : n, id + ' ' + w);
    assert.doesNotMatch(h, /undefined|NaN|null%|\[object/, id);
  }
  for (const id of Object.keys(els)) assert.doesNotMatch(els[id].innerHTML + els[id].textContent, /undefined|NaN|\[object/, id);
});

test('a style that owns nothing says so and why', async () => {
  const { els, api } = await render((f) => { f.doc.styles.oneil.holdings = []; f.doc.styles.oneil.note = 'The market is in a correction.'; });
  api.choose('oneil');
  assert.match(els['is-one'].innerHTML, /It owns nothing and waits in Treasury bills\. The market is in a correction\./);
  assert.match(els['is-read'].innerHTML, /O’Neil/);
});

test('the verdicts are the record’s own, and no style is offered for today unless the test found one', async () => {
  const { els } = await render((f) => { Object.values(f.record.styles).forEach((x) => { x.suits = []; }); f.record.styles.soros.verdict = 'weak'; });
  assert.match(els['is-state'].innerHTML, /names no style for today/);
  assert.match(els['is-sum'].innerHTML.split('data-s="soros"')[1].split('</tr>')[0], /Weak/);
});

test('a day-old record shows no result yet, and rebuilt entries are named as such', async () => {
  const { els } = await render((f) => { f.doc.days_live = 0; });
  assert.match(els['is-track'].innerHTML, /first live results show after the next close/);
  assert.match(els['is-track'].innerHTML, /rebuilt by running its rules/);
  assert.match(els['is-sum'].innerHTML, /starts now/);
});

test('without the test record the page still opens', async () => {
  const { els } = await render((f) => { delete f.record; });
  assert.equal(els['s-test'].hidden, true);
  assert.equal(count(els['is-sum'].innerHTML, /<tr data-s=/g), 13);
});

test('an order without free money is shown as a signal and not counted as an order', async () => {
  const { els } = await render((f) => { const o = f.doc.styles.turtles.orders[0]; f.doc.styles.turtles.orders = [{ ...o, do: 'buy', size: 0.2, gets: 0 }, { ...o, do: 'buy', size: 0.2, gets: 0.11 }]; });
  assert.match(els['is-ord'].innerHTML, /no money free, so it stays a signal/);
  assert.match(els['is-ord'].innerHTML, /11% of its money/);
  assert.match(els['is-ord-sub'].textContent, /^1 order and 1 signal without free money/);
  assert.match(els['is-read'].innerHTML, /One order waits for the next close, from The Turtles/);
});

test('a link to one style opens it', async () => {
  const { els } = await render(null, '#style=dalio');
  assert.match(els['is-one'].innerHTML, /Nobody knows what comes next/);
});
