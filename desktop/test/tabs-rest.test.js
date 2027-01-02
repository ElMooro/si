'use strict';
// Resting tabs (2027-01-01): a tab not looked at for a while gives its memory back and opens again where it was.
const test = require('node:test');
const assert = require('node:assert');
const Module = require('module');

class FakeWC {
  constructor() { this.url = ''; this.loads = []; this.handlers = {}; this.audible = false; this.destroyed = false; this.history = [] }
  loadURL(u) { this.url = u; this.loads.push(['url', u]); this.history.push(u); return Promise.resolve(); }
  loadFile(f, o) { this.url = 'file:///offline.html?code=' + o.query.code; this.loads.push(['file', o.query.code, o.query.url]); this.history.push(this.url); return Promise.resolve(); }
  getURL() { return this.url; }
  on(ev, fn) { (this.handlers[ev] = this.handlers[ev] || []).push(fn); }
  fire(ev, ...a) { for (const f of this.handlers[ev] || []) f(...a); }
  isDestroyed() { return this.destroyed; }
  isCurrentlyAudible() { return this.audible; }
  setWindowOpenHandler() {} focus() {} setZoomFactor() {} getZoomFactor() { return 1; } close() { this.destroyed = true; }
  forcefullyCrashRenderer() { this.fire('render-process-gone', {}, { reason: 'killed' }); }
  get navigationHistory() { const h = this.history; return { canGoBack: () => h.length > 1, canGoForward: () => false, clear: () => { h.splice(0, h.length - 1); } }; }
}
class FakeView { constructor() { this.webContents = new FakeWC(); } setBackgroundColor() {} setVisible(v) { this.visible = v; } setBounds() {} }
const realLoad = Module._load;
Module._load = function (req, ...rest) {
  if (req === 'electron') return { WebContentsView: FakeView, shell: { openExternal: async () => {} }, Menu: { buildFromTemplate: () => ({ popup() {} }) }, clipboard: {} };
  return realLoad.call(this, req, ...rest);
};
const { Tabs } = require('../src/main/tabs');

function make({ free = 8 } = {}) {
  let now = 1e6, gb = free;
  const store = { d: {}, get(k) { return this.d[k]; }, set(k, v) { this.d[k] = v; } };
  const win = { contentView: { addChildView() {}, removeChildView() {} } };
  const tabs = new Tabs({ win, session: {}, pagePreload: 'p', offlineFile: 'offline.html', store, homeUrl: 'https://justhodl.ai/chart.html', getBounds: () => ({}), freeGb: () => gb, now: () => now });
  return { tabs, store, tick: (ms) => { now += ms; }, setFree: (v) => { gb = v; } };
}
const settle = (t) => { t.view.webContents.fire('did-stop-loading'); t.loading = false; };

test('a tab not looked at for 20 minutes rests, keeps its address and name, and opens again where it was', () => {
  const { tabs, tick } = make();
  const chart = tabs.create('https://justhodl.ai/chart.html#s=SPY', { pinned: true, id: 'chart' });
  const a = tabs.create('https://justhodl.ai/chart.html#s=NVDA&tf=1h', { activate: true });
  settle(chart); settle(a);
  a.title = 'NVDA';
  tabs.activate('chart');
  tick(19 * 60 * 1000); assert.strictEqual(tabs.restIdle(), 0);
  tick(2 * 60 * 1000); assert.strictEqual(tabs.restIdle(), 1);
  assert.ok(a.asleep);
  assert.deepStrictEqual(a.view.webContents.loads.at(-1), ['file', 'asleep', 'https://justhodl.ai/chart.html#s=NVDA&tf=1h']);
  assert.strictEqual(a.title, 'NVDA');
  assert.strictEqual(tabs.state().tabs.find(t => t.id === a.id).asleep, true);
  assert.ok(!chart.asleep, 'the main chart never rests');
  tabs.activate(a.id);
  assert.ok(!a.asleep);
  assert.deepStrictEqual(a.view.webContents.loads.at(-1), ['url', 'https://justhodl.ai/chart.html#s=NVDA&tf=1h']);
});

test('while memory is short, tabs unseen for 2 minutes rest, the longest unseen first, three at most a minute', () => {
  const { tabs, tick, setFree } = make();
  const chart = tabs.create('https://justhodl.ai/chart.html', { pinned: true, id: 'chart' }); settle(chart);
  const list = [1, 2, 3, 4, 5].map(i => { const t = tabs.create('https://justhodl.ai/p' + i + '.html'); settle(t); tick(1000); return t; });
  tabs.activate('chart');
  tick(3 * 60 * 1000);
  assert.strictEqual(tabs.restIdle(), 0, 'enough memory: nothing rests yet');
  setFree(1.2);
  assert.strictEqual(tabs.restIdle(), 3);
  assert.deepStrictEqual(list.map(t => !!t.asleep), [true, true, true, false, false]);
});

test('a tab playing sound, still opening, or holding a post being written does not rest', () => {
  const { tabs, tick } = make();
  const chart = tabs.create('https://justhodl.ai/chart.html', { pinned: true, id: 'chart' }); settle(chart);
  const sound = tabs.create('https://justhodl.ai/a.html'); settle(sound); sound.view.webContents.audible = true;
  const opening = tabs.create('https://justhodl.ai/b.html');
  const post = tabs.create('https://x.com/intent/tweet?text=hi'); settle(post);
  tabs.activate('chart');
  tick(30 * 60 * 1000);
  assert.strictEqual(tabs.restIdle(), 0);
  assert.ok(opening.loading);
});

test('tabs brought back at start rest until opened, and only the one he was on loads', () => {
  const { tabs } = make();
  tabs.create('https://justhodl.ai/chart.html', { pinned: true, id: 'chart' });
  const b = tabs.create('https://justhodl.ai/engines.html', { activate: false, asleep: true, title: 'Engines' });
  assert.ok(b.asleep);
  assert.strictEqual(b.title, 'Engines');
  assert.deepStrictEqual(b.view.webContents.loads, [['file', 'asleep', 'https://justhodl.ai/engines.html']]);
  b.view.webContents.fire('page-title-updated', {}, 'Resting');
  assert.strictEqual(b.title, 'Engines', 'the resting page does not rename the tab');
  tabs.activate(b.id);
  assert.deepStrictEqual(b.view.webContents.loads.at(-1), ['url', 'https://justhodl.ai/engines.html']);
});

test('a crashed tab out of view rests; the page in view starts again once by itself, a second crash shows Reload', async () => {
  const { tabs, tick } = make();
  const chart = tabs.create('https://justhodl.ai/chart.html', { pinned: true, id: 'chart' }); settle(chart);
  const a = tabs.create('https://justhodl.ai/a.html'); settle(a);
  tabs.activate('chart');
  a.view.webContents.fire('render-process-gone', {}, { reason: 'oom' });
  assert.ok(a.asleep && !a.crashed);
  chart.view.webContents.fire('render-process-gone', {}, { reason: 'oom' });
  assert.ok(!chart.crashed);
  await new Promise(r => setTimeout(r, 900));
  assert.deepStrictEqual(chart.view.webContents.loads.at(-1), ['url', 'https://justhodl.ai/chart.html']);
  tick(30 * 1000);
  chart.view.webContents.fire('render-process-gone', {}, { reason: 'oom' });
  assert.ok(chart.crashed);
  assert.strictEqual(chart.view.webContents.loads.at(-1)[1], 'crash');
});

test('a page in view that stops answering for 45 seconds is stopped and says so', async () => {
  const { tabs } = make();
  const chart = tabs.create('https://justhodl.ai/chart.html', { pinned: true, id: 'chart' }); settle(chart);
  tabs.hungMs = 20;
  chart.view.webContents.fire('unresponsive');
  await new Promise(r => setTimeout(r, 60));
  assert.ok(chart.crashed);
  assert.strictEqual(chart.view.webContents.loads.at(-1)[1], 'hung');
});
