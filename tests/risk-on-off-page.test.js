'use strict';
// risk-on-off.html + jh-risk-on-off.js in a small fake page, on a document the engine made from made-up numbers.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'risk-on-off.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-risk-on-off.js'), 'utf8');
const { doc: DOC, hist: HIST, one: ONE, lists: LISTS } = JSON.parse(fs.readFileSync(path.join(R, 'tests/fixtures/risk-on-off/doc.json'), 'utf8'));
const RV = { engines: [{ engine: 'Alarm board', page: '/alarm-board.html', read: '3 of 4 flashing', lean: { risk: 'down' }, as_of: '2026-12-30' }, { engine: 'Volatility regime', page: 'javascript:x', read: 'Normal', lean: { risk: 'up' }, as_of: '2026-12-30' }, { engine: 'US cycle', lean: { growth: 'up' } }], axes: [{ id: 'risk', before: { score: -0.235, call: 'down', n_legs: 16 } }] };

function el(id, width) { let html = ''; const a = {}; return { id, textContent: '', value: '', hidden: false, className: '', style: {}, onclick: null, onchange: null, clientWidth: width, get innerHTML() { return html; }, set innerHTML(v) { html = String(v); }, getAttribute(k) { return a[k] || null; }, setAttribute(k, v) { a[k] = String(v); }, scrollIntoView() { this.seen = true; } }; }
async function render(width, { change, status, hash } = {}) {
  const els = {}, doc = JSON.parse(JSON.stringify(DOC)), asked = [];
  if (change) change(doc);
  const document = { readyState: 'complete', documentElement: el('html', width), getElementById(id) { if (!els[id] && PAGE.includes('id="' + id + '"')) els[id] = el(id, width); return els[id] || null; }, addEventListener() {} };
  const window = { addEventListener() {}, innerWidth: width, innerHeight: 900, console: { error() {} } };
  const fetch = (u) => { asked.push(u); const m = /\/m\/(\w+)\.json/.exec(u); return Promise.resolve({ ok: !status, status: status || 200, json: () => Promise.resolve(m ? Object.assign({}, ONE, { id: m[1] }) : /history/.test(u) ? HIST : /lists/.test(u) ? LISTS : /regime-verdict/.test(u) ? RV : doc) }); };
  const ctx = { window, document, location: { hash: hash || '' }, Date, Math, JSON, console, isFinite, setTimeout, clearTimeout, fetch };
  vm.createContext(ctx); vm.runInContext(JS, ctx);
  for (let i = 0; i < 40; i++) await new Promise((r) => setImmediate(r));
  return { els, window, document, asked };
}
const count = (s, re) => (s.match(re) || []).length;
const press = (e, k, attr) => e.onclick({ target: { closest: (s) => (s === '[' + (attr || 'data-k') + ']' ? { getAttribute: () => k } : null) } });
const V = DOC.metrics.filter((m) => m.votes);

test('the page holds every element the script fills, stays black and keeps its own order', () => {
  for (const m of JS.matchAll(/(?:\$|chips|box|bars)\('([a-z0-9-]+)'/g)) assert.ok(PAGE.includes('id="' + m[1] + '"'), m[1]);
  assert.match(PAGE, /<body data-jh-no-view="1">/); assert.match(PAGE, /data-jh-own-order="1"/); assert.match(PAGE, /jh-reskin-skip/); assert.match(PAGE, /html,body\{background:#000!important\}/);
  assert.match(PAGE, /<meta name="jh-primary-engine" content="justhodl-risk-on-off">/);
});

for (const width of [1400, 340]) {
  test('every part draws at ' + width + ' pixels, with no hole in the numbers', async () => {
    const { els, window, document } = await render(width);
    assert.deepEqual([...(window.__roErr || [])], []);
    assert.equal(document.documentElement.getAttribute('data-ro-ready'), '1'); assert.equal(document.documentElement.getAttribute('data-ro-one'), 'spx');
    for (const k of Object.keys(els)) assert.doesNotMatch(els[k].innerHTML + els[k].textContent, /NaN|undefined|Infinity|\[object|null/, k);
    assert.equal(count(els['ro-cells'].innerHTML, /<g data-id/g), V.length);
    assert.equal(count(els['ro-votes'].innerHTML, /<tr class="pick/g), DOC.metrics.length);
    assert.equal(count(els['ro-map'].innerHTML, /<g data-id/g), V.length);
    assert.equal(count(els['ro-panels'].innerHTML, /<svg/g), 4); assert.equal(count(els['ro-crises'].innerHTML, /<tr class="pick"/g), V.length); assert.equal(count(els['ro-lists-tiles'].innerHTML, /<button/g), 2);
    assert.equal(count(els['ro-spells'].innerHTML, /<tr/g) - 1, DOC.spells.length);
    for (const k of ['ro-m', 'ro-my', 'ro-spx', 'ro-score', 'ro-falls', 'ro-flip', 'ro-assets', 'ro-method']) assert.ok(els[k].innerHTML.length > 700, k);
  });
}

test('the call, its votes and what is missing for the other side are told as the document has them', async () => {
  const { els } = await render(1400), c = DOC.call;
  assert.match(els['ro-now'].innerHTML, c.state === 'on' ? /▲ RISK ON/ : /▼ RISK OFF/);
  assert.ok(els['ro-now'].innerHTML.includes(c.on + ' of 28 metrics say risk on'));
  assert.match(els['ro-now'].innerHTML, /chance alone does as well in/);
  const off = await render(1400, { change: (d) => { Object.assign(d.call, { state: 'off', on: 9, off: 18, more: 5, near: 6, strength: 'weak' }); d.metrics.filter((m) => m.votes).forEach((m, i) => { m.vote = i < 9 ? 1 : i === 9 ? 0 : -1; m.moves = i / 4; }); const v = d.metrics.filter((m) => m.votes).map((m) => m.id); d.call.to_off = v.slice(0, 9); d.call.to_on = v.slice(9); } });
  assert.match(off.els['ro-now'].innerHTML, /▼ RISK OFF/); assert.match(off.els['ro-now'].innerHTML, /1 sits on its line/); assert.match(off.els['ro-now'].innerHTML, /turns on when 5 more metrics change sides/);
  assert.match(off.els['ro-flip-words'].textContent, /^The 6 nearest are /); assert.match(off.els['ro-flip'].innerHTML, /the next move decides/);
  assert.ok(off.els['ro-flip'].innerHTML.indexOf('Would help turn it on') < off.els['ro-flip'].innerHTML.indexOf('Would push it back'));
  const far = await render(1400, { change: (d) => { d.call.near = null; } });
  assert.match(far.els['ro-flip-words'].textContent, /Too few metrics/);
});

test('each metric stands beside 1998, 2008, the repo crunch and 2020, the S&P 500 and the call on top', async () => {
  const { els } = await render(1400), names = () => [...els['ro-crises'].innerHTML.matchAll(/<tr class="[^"]*"[^>]*><th class="l">([^<]+)/g)].map((m) => m[1]);
  assert.deepEqual(names().slice(0, 3), ['S&amp;P 500', 'The call', 'The call until Jan 1, 2027']);
  const n = (f) => DOC.metrics.filter((m) => m.id !== 'spx' && f(m)).length;
  press(els['ro-cr'], 'l'); assert.equal(names().length - 3, n((m) => m.crisis.late.includes('1998')));
  press(els['ro-cr'], 'a'); assert.equal(names().length - 3, n((m) => m.crisis.all3));
  press(els['ro-cr'], 'all'); assert.equal(names().length - 3, DOC.metrics.length - 1);
  const late = DOC.metrics.find((m) => m.crisis.c98.s === 'late'), row = els['ro-crises'].innerHTML.split('data-id="' + late.id + '"')[1].split('</tr>')[0];
  assert.match(row, /starts too late/);
});

test('his own lists: the S&P 500 first, what held, what starts too late, and a stand-in is never counted', async () => {
  const { els } = await render(1400), h = () => els['ro-lists'].innerHTML;
  assert.ok(h().indexOf('S&amp;P 500') < h().indexOf('Made-up Pacific fund')); assert.ok(h().includes('votes in the call')); assert.ok(h().includes('Made-up &lt;company&gt;')); assert.ok(!h().includes('young fund'));
  assert.match(els['ro-lists-words'].textContent, /hold 3 tickers\. 1 of them held up/);
  press(els['ro-li'], 'ab'); assert.match(h(), /young fund/); assert.match(h(), /not counted: closest stand-in/);
  press(els['ro-li'], 'both'); press(els['ro-lr'], 'y'); assert.equal(count(h(), /<tr/g), 3); press(els['ro-lr'], 'x'); assert.match(h(), /No history of it could be found/);
  press(els['ro-lr'], 'all'); press(els['ro-lists-tiles'], '1'); assert.ok(!h().includes('Pacific fund')); press(els['ro-lists-tiles'], '1'); assert.ok(h().includes('Pacific fund'));
});

test('what a metric has to do is said in its own unit and in the right direction', async () => {
  const { window } = await render(1400), f = window.JHRiskOnOff.must;
  assert.equal(f({ vote: -1, side: 'above', unit: 'px', value: 7334.1, line: 7402.04 }), 'a close above 7,402, 0.9% higher');
  assert.equal(f({ vote: 1, side: 'above', unit: 'px', value: 110, line: 100 }), 'a close below 100.00, 9.1% lower');
  assert.equal(f({ vote: -1, side: 'below', unit: 'pct', value: 3.51, line: 2.98 }), 'below 2.98%, now 3.51%');
  assert.equal(f({ vote: 1, side: 'below', unit: 'pts', value: 16.8, line: 18.7 }), 'above 18.7, now 16.8');
  assert.equal(f({ vote: -1, side: 'above', unit: 'ratio', value: 2, line: 2.1, line_words: 'its 200-day average' }), 'has to gain 5.0% to reach its 200-day average');
});

test('the S&P 500 comes first in the markets, then the leaders of the order that is chosen', async () => {
  const { els } = await render(1400), order = () => [...els['ro-assets'].innerHTML.matchAll(/<th class="l">([^<]+)<small>/g)].map((m) => m[1].replace('&amp;', '&'));
  const by = (f) => DOC.assets.filter((x) => x.late && x.id !== 'SPX').sort(f).map((x) => x.name);
  assert.deepEqual(order(), ['S&P 500', ...by((a, b) => b.late.on.year - a.late.on.year)]);
  press(els['ro-asseto'], 'off'); assert.deepEqual(order(), ['S&P 500', ...by((a, b) => b.late.off.year - a.late.off.year)]);
});

test('the other engines stand beside the call, the ones that disagree first, and no address is trusted blindly', async () => {
  const { els } = await render(1400), h = els['ro-others'].innerHTML;
  assert.equal(count(h, /<tr/g), 3); assert.ok(!h.includes('javascript:')); assert.ok(!h.includes('US cycle'));
  const first = DOC.call.state === 'on' ? 'Alarm board' : 'Volatility regime'; assert.ok(h.indexOf(first) < h.indexOf(first === 'Alarm board' ? 'Volatility regime' : 'Alarm board'));
  assert.match(els['ro-others-sub'].textContent, /^1 agree, 1 say the opposite/); assert.match(els['ro-others-words'].textContent, /would say risk off today \(−0\.24\)/);
});

test('chips change the view, a metric opens its own document, a link opens it straight', async () => {
  const { els, asked, document } = await render(1400);
  for (const [id, k, look] of [['ro-grp', 'Credit', 'ro-votes'], ['ro-oner', '1996', 'ro-m'], ['ro-pastr', '2016', 'ro-spx'], ['ro-pastv', 'year', 'ro-score'], ['ro-assetp', 'all', 'ro-assets']]) { const was = els[look].innerHTML; press(els[id], k); assert.notEqual(els[look].innerHTML, was, id); }
  press(els['ro-votes'], 'vix', 'data-id'); for (let i = 0; i < 10; i++) await new Promise((r) => setImmediate(r));
  assert.equal(document.documentElement.getAttribute('data-ro-one'), 'vix'); assert.ok(asked.includes('/data/risk-on-off/m/vix.json') && els['s-one'].seen);
  assert.equal((await render(1400, { hash: '#m=hy' })).document.documentElement.getAttribute('data-ro-one'), 'hy');
});

test('a missing document is said', async () => {
  const { els } = await render(1400, { status: 503 });
  assert.match(els['ro-status'].textContent, /could not be read \(HTTP 503\)/);
});

test('its icon, its commands and its place in the Windows app', () => {
  const T = require(path.join(R, 'jh-tool-cats.js')), c = T.cats.find((x) => x.id === 't-onoff');
  assert.equal(c.label, 'Risk on, risk off'); for (const [href] of c.links) { const h = href.split('#')[1]; assert.ok(!h || PAGE.includes('id="' + h + '"'), href); }
  assert.equal(fs.readFileSync(path.join(R, 'jh-tool-cats.js'), 'utf8'), fs.readFileSync(path.join(R, 'desktop/src/shared/toolcats.js'), 'utf8'));
  const go = fs.readFileSync(path.join(R, 'jh-chart-bbgo.js'), 'utf8'); assert.match(go, /id: "ONOFF"/); assert.match(go, /id: "RISKON"/);
  assert.match(fs.readFileSync(path.join(R, 'desktop/registry.json'), 'utf8'), /page:\/risk-on-off\.html/);
  assert.ok(V.length === 28);
});
