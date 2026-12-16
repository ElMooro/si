'use strict';
// Khalid, 2026-12-14: "The indicators should have 2 color tags bright marker red and bright marker yellow the ones i color tag red
// should automatically move under a new drop drop down tab called VIP which sits right next to indicators".
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const V = fs.readFileSync(path.join(R, 'jh-chart-vip.js'), 'utf8');
const AIDESK = fs.readFileSync(path.join(R, 'jh-chart-ai-desk.js'), 'utf8');
const ENGINE = fs.readFileSync(path.join(R, 'jh-chart-engine.js'), 'utf8');
const INDUX = fs.readFileSync(path.join(R, 'jh-chart-indux.js'), 'utf8');

function box() {
  const store = {};
  const doc = { readyState: 'loading', addEventListener() {}, getElementById() { return null; } };
  const win = { document: doc, localStorage: { getItem: (k) => (k in store ? store[k] : null), setItem: (k, v) => { store[k] = String(v); } } };
  vm.runInNewContext(V, { window: win, setInterval() {}, setTimeout() {} });
  return { win, store };
}

test('parses, and jh-chart-ai-desk.js loads it once', () => {
  new vm.Script(V, { filename: 'jh-chart-vip.js' });
  new vm.Script(AIDESK, { filename: 'jh-chart-ai-desk.js' });
  assert.match(AIDESK, /s\.src = "\/jh-chart-vip\.js\?v=\d+";/);
  assert.match(AIDESK, /__jhVipBoot/);
});

test('a dot cycles none, red, yellow, none, and the marks stay in the browser', () => {
  const { win, store } = box();
  const T = win.jhIndTags;
  assert.equal(T.get('rsi'), '');
  assert.equal(T.cycle('rsi'), 'red');
  assert.deepEqual(Array.from(T.red()), ['rsi']);
  assert.equal(T.cycle('rsi'), 'yellow');
  assert.deepEqual(Array.from(T.red()), []);
  assert.equal(T.cycle('rsi'), '');
  assert.equal(T.set('macd', 'red'), 'red');
  assert.equal(T.set('macd', 'purple'), '');
  assert.equal(JSON.parse(store['jh-chart-ind-tags']).macd, undefined);
});

test('bright marker red and bright marker yellow, painted like a highlighter', () => {
  assert.ok(V.includes('var RED = "#ff1744", YEL = "#ffea00";'));
  assert.ok(V.includes('.jhv-red{background:'));
  assert.ok(V.includes('.jhv-yellow{background:'));
});

test('red ones leave the Indicators drop-down and the VIP button sits right after Indicators', () => {
  assert.ok(V.includes('row.classList.toggle("jhv-gone", c === "red" && !searching);'));
  assert.ok(V.includes('cur.id = "btn-vip";'));
  assert.ok(V.includes('bar.insertBefore(cur, ind.nextSibling)'));
  assert.ok(ENGINE.includes("id=btn-ind "), 'the engine still draws the Indicators button');
  assert.ok(ENGINE.includes("data-tog='"), 'the drop-down rows still carry data-tog');
  assert.ok(INDUX.includes("data-add='"), 'the full list rows still carry data-add');
  for (const fn of ['jhToggleIndicator', 'jhIndicatorOn']) {
    assert.ok(V.includes('root.' + fn), fn);
    assert.ok(ENGINE.includes('window.' + fn + '='), fn);
  }
});

test('no made-up numbers', () => { assert.ok(!/Math\.random/.test(V)); });

test('the tag dot is centred on its indicator row (Khalid, Dec 14 16:56 UTC: "isnt really alligned")', () => {
  const src = require('node:fs').readFileSync(require('node:path').join(__dirname, '..', 'jh-chart-vip.js'), 'utf8');
  assert.ok(src.includes('#menu .irow>.jhv-tag,#indlist .irow>.jhv-tag,#jhv-menu .row>.jhv-tag{align-self:center;margin-top:0;margin-bottom:0}'));
});

// Khalid, 2026-12-15: "add chart-pro chart as a second chart i can pull up ... keep it as main ... put it under VIP or smthg where its almost like a tool".
test('VIP > Tools > Second chart opens chart-pro on the main chart symbol, and chart.html stays the main chart', () => {
  assert.ok(V.includes("<div class=lab>Tools</div>"), 'a Tools part at the top of the VIP menu');
  assert.ok(V.includes("data-tool=second"), 'the Second chart row');
  assert.ok(V.indexOf("<div class=lab>Tools</div>") < V.indexOf("<div class=lab>VIP indicators</div>"), 'tools first');
  assert.ok(V.includes('function activeSym() { var a = root.jhActive;'), 'carries the main chart symbol');
  assert.ok(V.includes('sym !== secondSym'), 'reloads only when the symbol changed');
  assert.ok(V.includes("e.key === \"Escape\" && second && second.classList.contains(\"on\")"), 'Esc closes it');
  const { win } = box();
  assert.equal(typeof win.jhSecondChart.open, 'function');
  assert.equal(win.jhSecondChart.url('NVDA'), '/chart-pro.html?s=NVDA');
  assert.equal(win.jhSecondChart.url('BRK.B'), '/chart-pro.html?s=BRK.B');
  assert.equal(win.jhSecondChart.url('A&B'), '/chart-pro.html?s=A%26B');
  assert.equal(win.jhSecondChart.url(''), '/chart-pro.html');
  assert.ok(fs.existsSync(path.join(R, 'chart-pro.html')));
  assert.match(AIDESK, /s\.src = "\/jh-chart-vip\.js\?v=5";/);
});

test('the second chart window keeps chart-pro tidy: site banners and floating panels hidden inside it only', () => {
  assert.ok(V.includes('function tidySecond(f)'));
  for (const sel of ['#jh-chrome', '.jh-inv-v2-ticker', '#jh-chart-dock', '#jhpai-fab', '#jh-capital-structure-status']) assert.ok(V.includes(sel), sel);
  assert.ok(V.includes('st.id = "jh-second-tidy"'));
  assert.ok(V.includes(".header>.brand,.header>.nav-links,#search-coverage{display:none!important}"), "second chart hides chart-pro brand line, site links and search-index strip");
});
