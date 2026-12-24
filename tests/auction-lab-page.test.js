'use strict';
// auctions.html + jh-auction-lab.js in a small fake page, with a thinned copy of the documents the engine wrote.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'auctions.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-auction-lab.js'), 'utf8');
const FIX = JSON.parse(fs.readFileSync(path.join(R, 'tests/fixtures/auction-lab/doc.json'), 'utf8'));

function el(id, width) {
  let html = ''; const a = {};
  return { id, textContent: '', hidden: false, style: {}, onclick: null, onchange: null, value: '', options: [], clientWidth: width, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); this.options = html.match(/<option/g) || []; },
    getAttribute(k) { return k in a ? a[k] : null; }, setAttribute(k, v) { a[k] = String(v); }, scrollIntoView() {} };
}
async function render(width, change, status) {
  const els = {}, fix = JSON.parse(JSON.stringify(FIX)); if (change) change(fix);
  const html = el('html', width);
  const document = { readyState: 'complete', documentElement: html, getElementById(id) { if (!els[id] && (PAGE.includes('id="' + id + '"') || /^al-(px|lx|wx|tx)$/.test(id))) els[id] = el(id, width); return els[id] || null; }, addEventListener() {} };
  const window = { addEventListener() {}, innerWidth: width, innerHeight: 900, console: { error() {} } };
  const ctx = { window, document, location: { hash: '', search: '' }, Date, Math, JSON, console, isFinite, setTimeout, clearTimeout, fetch: (u) => Promise.resolve({ ok: !status, status: status || 200, json: () => Promise.resolve(/history/.test(u) ? fix.history : fix.doc) }) };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r));
  return { els, window, document };
}
const count = (s, re) => (s.match(re) || []).length;
const clean = (els) => { for (const k of Object.keys(els)) assert.doesNotMatch(els[k].innerHTML + els[k].textContent, /NaN|undefined|Infinity|\[object|>null/, k); };

test('the page holds every element the script fills, stays black and keeps its own order', () => {
  for (const m of JS.matchAll(/(?:\$|chips|box|key)\('([a-z0-9-]+)'/g)) if (!/^al-(px|lx|wx|tx)$/.test(m[1])) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /<body data-jh-no-view="1">/);
  assert.match(PAGE, /data-jh-own-order="1"/);
  assert.match(PAGE, /jh-reskin-skip/);
  assert.match(JS, /jh-reskin-skip/);
  assert.match(PAGE, /html,body\{background:#000!important\}/);
  assert.match(PAGE, /href="\/auction-inputs\.html"/);
  assert.match(PAGE, /href="\/treasury-buyers\.html"/);
  assert.match(PAGE, /this is not the Fed/);
});

for (const width of [1200, 340]) {
  test('every part draws at ' + width + ' pixels, with no hole in the numbers', async () => {
    const { els, window, document } = await render(width);
    assert.deepEqual([...(window.__alErr || [])], []);
    assert.equal(document.documentElement.getAttribute('data-al-ready'), '1');
    clean(els);
    assert.equal(count(els['al-cards'].innerHTML, /<article/g), FIX.doc.days[0].cards.length);
    assert.equal(count(els['al-board'].innerHTML, /class="pick"/g), FIX.doc.board.length);
    assert.match(els['al-board'].innerHTML, /<tbody><tr><th class="l">S&amp;P 500/);                         // his rule: S&P 500 on top of every list
    assert.equal(count(els['al-events'].innerHTML, /<tr/g), FIX.doc.events.length + 2);
    assert.ok(count(els['al-path'].innerHTML, /<path/g) >= 4);
    assert.ok(count(els['al-dots'].innerHTML, /<circle/g) >= 25);
    assert.ok(count(els['al-grid'].innerHTML, /<rect/g) > 700);
    assert.ok(count(els['al-term'].innerHTML, /<circle/g) > 100);
    assert.equal(count(els['al-alarm'].innerHTML, /<circle/g), FIX.doc.alarm.hits.length + 2);
    assert.match(els['al-test-note'].textContent, /false alarms/);
    for (const k of ['al-path', 'al-line', 'al-term', 'al-who', 'al-size']) for (const x of [0, width / 2, width]) assert.doesNotMatch(els[k].__x(x), /NaN|undefined/, k);
  });
}

test('every button redraws its part', async () => {
  const { els, window } = await render(1200);
  let n = 0;
  for (const id of ['al-days', 'al-pm', 'al-dw', 'al-lv', 'al-lr', 'al-tt', 'al-tm', 'al-tr', 'al-gm', 'al-wg', 'al-sg']) {
    for (const k of [...els[id].innerHTML.matchAll(/data-k="([^"]+)"/g)].map((m) => m[1])) { els[id].onclick({ target: { closest: () => ({ getAttribute: () => k }) } }); n++; clean(els); }
  }
  els['al-pe'].value = '2008-09-29s'; els['al-pe'].onchange(); assert.match(els['al-pkey'].innerHTML, /Lehman/);
  assert.ok(n > 50, n); assert.deepEqual([...(window.__alErr || [])], []);
});

test('missing pieces leave the rest standing, a failed read says so', async () => {
  const a = await render(1200, (f) => { f.doc.who = null; f.doc.ahead = { sales: [], buybacks: [] }; f.doc.says.now = ''; });
  assert.deepEqual([...(a.window.__alErr || [])], []); clean(a.els);
  assert.match(a.els['al-next'].innerHTML, /announced no sale/);
  const b = await render(1200, null, 503);
  assert.match(b.els['al-status'].textContent, /could not be read \(HTTP 503\)/);
});
