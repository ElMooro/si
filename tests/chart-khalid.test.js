'use strict';
// Khalid, 2026-12-13: "add a drop down called: khalid everything i favorite in chart tools should go there".
// jh-chart-khalid.js adds a star to every chart-tool menu and a "Khalid" button on the top bar listing what is starred.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const K = fs.readFileSync(path.join(R, 'jh-chart-khalid.js'), 'utf8');
const AIDESK = fs.readFileSync(path.join(R, 'jh-chart-ai-desk.js'), 'utf8');
const ENGINE = fs.readFileSync(path.join(R, 'jh-chart-engine.js'), 'utf8');

test('parses, and jh-chart-ai-desk.js loads it once', () => {
  new vm.Script(K, { filename: 'jh-chart-khalid.js' });
  new vm.Script(AIDESK, { filename: 'jh-chart-ai-desk.js' });
  assert.match(AIDESK, /s\.src = "\/jh-chart-khalid\.js\?v=\d+";/);
  assert.match(AIDESK, /__jhKhalidBoot/);
});

test('stars every chart-tool menu the engine draws, and replays each with the engine\'s own call', () => {
  assert.ok(K.includes('var ATTR = { m: "mode", k: "kind", sc: "sc", tf: "tf", t: "tool" };'));
  for (const a of ["data-m='", "data-k='", "data-sc='", "data-tf='", "data-t='"]) assert.ok(ENGINE.includes(a), a);
  for (const fn of ['jhToggleIndicator', 'jhSetMode', 'jhSetKind', 'jhSetScale', 'jhSetTf', 'jhSetTool', 'jhGetView', 'jhIndicatorOn']) {
    assert.ok(K.includes('root.' + fn), fn);
    assert.ok(ENGINE.includes('window.' + fn + '='), fn);
  }
  assert.ok(K.includes('jhIndFavList'), 'indicator stars already kept by jh-chart-indux.js come along');
});

test('the button sits right after Indicators and is put back after each top-bar redraw', () => {
  assert.ok(K.includes('b.id = "btn-khalid";'));
  assert.ok(K.includes('doc.getElementById("btn-ind")'));
  assert.ok(K.includes('observe("tfbar", function () { ensureButton(); themeIcon(); }, false);'));
});

test('the top bar keeps one line: tighter padding and the Day/Night switch as an icon', () => {
  assert.ok(K.includes('#tfbar>button{padding-left:8px;padding-right:8px}'));
  assert.ok(K.includes('content:attr(data-ic)'));
  assert.ok(K.includes('t.setAttribute("data-ic", ic)'));
});

test('the info lines above the chart are hidden so the chart gets the room', () => {
  assert.ok(K.includes('#quote,#etfhud,#volhud{display:none!important}'));
});

test('starring and unstarring keeps one entry per tool', () => {
  const store = {};
  const win = { document: { readyState: 'loading', addEventListener() {}, getElementById() { return null; } }, localStorage: { getItem: (k) => store[k] ?? null, setItem: (k, v) => { store[k] = String(v); } } };
  vm.runInNewContext(K, { window: win, setInterval() {}, MutationObserver: undefined });
  const k = win.jhKhalid;
  assert.equal(k.toggle('mode', 'vel', 'Velocity'), true);
  assert.equal(k.toggle('tool', 'fib', 'Fib Retracement'), true);
  assert.equal(k.has('mode', 'vel'), true);
  assert.equal(k.toggle('mode', 'vel'), false);
  assert.deepEqual(JSON.parse(store['jh-khalid-favs']), [{ t: 'tool', id: 'fib', l: 'Fib Retracement' }]);
});
