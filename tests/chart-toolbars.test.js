'use strict';
// Khalid, 2026-12-16 15:40 UTC: "Few things add all tools and bottom and left to my chart and chart pro. Where it says simple
// i want a drop down menu like thag where i can switch betwen my main chart and 2nd chart. I sant my search bar to be
// designed like this search everything. Color tabs etc"
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');

function el() {
  return {
    style: {}, dataset: {}, children: [], classList: { add() {}, remove() {}, toggle() {}, contains: () => false },
    appendChild(c) { this.children.push(c); return c; }, insertBefore(c) { return c; }, addEventListener() {}, setAttribute() {},
    getAttribute: () => null, hasAttribute: () => false, querySelector: () => null, querySelectorAll: () => [], remove() {},
  };
}
function ctxFor(pathname, extra) {
  const store = {};
  const ctx = Object.assign({
    Math, Date, Object, Array, String, Number, Promise, JSON, isFinite, isNaN, parseInt, Map, Set, RegExp, Error, URLSearchParams,
    setInterval: () => 0, setTimeout: () => 0, clearTimeout() {}, clearInterval() {}, requestAnimationFrame: () => 0,
    localStorage: { getItem: (k) => (k in store ? store[k] : null), setItem: (k, v) => { store[k] = String(v); }, removeItem: (k) => { delete store[k]; } },
    getComputedStyle: () => ({ position: 'relative' }),
    location: { pathname, search: '', hash: '', href: pathname, replace(u) { ctx.__replaced = u; } },
    document: {
      readyState: 'complete', head: el(), body: el(), documentElement: el(), createElement: el, createElementNS: el,
      getElementById: () => null, querySelector: () => null, querySelectorAll: () => [], addEventListener() {},
    },
    MutationObserver: function () { return { observe() {}, disconnect() {} }; },
    Event: function (t) { this.type = t; },
    open() {},
  }, extra || {});
  ctx.window = ctx; ctx.addEventListener = () => {}; ctx.dispatchEvent = () => {};
  ctx.__store = store;
  return ctx;
}
function run(file, ctx) { vm.runInNewContext(read(file), ctx); return ctx; }

/* ---------------------------------------------------------------- second chart: tool bars */
test('the second chart gets every drawing tool, in groups, with our own icons', () => {
  const c = run('jh-draw-kit.js', ctxFor('/index.html'));
  const K = c.JHDrawKit;
  const ids = Object.keys(K.TOOLS);
  assert.ok(ids.length >= 45, 'tools: ' + ids.length);
  for (const must of ['trend', 'ray', 'ext', 'hline', 'vline', 'chan', 'fork', 'fib', 'fibx', 'gbox', 'rect', 'ell', 'text', 'note',
    'xabcd', 'hs', 'ell5', 'longp', 'shortp', 'prange', 'drange', 'measure', 'brush', 'eraser', 'zoomt']) assert.ok(K.TOOLS[must], must);
  // every tool sits in a group, every icon is drawn
  const grouped = new Set();
  K.GROUPS.forEach((g) => (g.tools || g[2] || []).forEach((t) => grouped.add(t)));
  ids.forEach((t) => assert.ok(grouped.has(t), 'not in a group: ' + t));
  ids.forEach((t) => assert.match(K.ICONS[K.TOOLS[t][1]] || '', /^<svg/, 'icon ' + t));
  K.DEF_FAVS.forEach((t) => assert.ok(K.TOOLS[t], 'quick tool ' + t));
  // the bottom bar has go to date and the clock
  assert.ok(K.ICONS.cal && K.ICONS.dots);
  assert.match(K._geom.clockText(), /^\d\d:\d\d:\d\d UTC([+-]\d{1,2}(:\d\d)?)?$/);
});

test('drawings stay on their bars: times and bar positions convert both ways, also past the last bar', () => {
  const c = run('jh-draw-kit.js', ctxFor('/index.html'));
  const G = c.JHDrawKit._geom;
  const day = (s) => Date.parse(s + 'T00:00:00Z') / 1000;
  const data = ['2026-12-07', '2026-12-08', '2026-12-09', '2026-12-10', '2026-12-11', '2026-12-14', '2026-12-15'].map((d) => ({ time: d, close: 1 }));
  const T = G.times({ series: { data: () => data } });
  assert.equal(T.n, 7);
  assert.equal(G.toNum({ year: 2026, month: 12, day: 7 }), day('2026-12-07'));
  assert.equal(G.logicalAt(T, day('2026-12-07')), 0);
  assert.equal(G.logicalAt(T, day('2026-12-14')), 5);
  assert.equal(G.timeAt(T, 5), day('2026-12-14'));
  assert.ok(Math.abs(G.timeAt(T, G.logicalAt(T, day('2026-12-12'))) - day('2026-12-12')) < 1);  // weekend inside a gap
  assert.equal(G.timeAt(T, 8), day('2026-12-15') + 2 * T.step);                                // future space keeps the step
  const [a, b] = G.extendTo({ x: 10, y: 10 }, { x: 20, y: 20 }, 100, 100, false);
  assert.deepEqual([a.x, b.x, b.y], [10, 100, 100]);
});

test('the kit only mounts itself on the second chart and keeps the look (black, fluorescent green)', () => {
  const src = read('jh-draw-kit.js');
  assert.match(src, /jh-reskin-skip/);
  assert.match(src, /chart-pro\(\\\.html\)\?\$/);
  assert.match(src, /#39ff14/);
  assert.doesNotMatch(src, /tradingview|TradingView/);
  // chart-pro declares its state with const: the kit reads it as a global name, not window.State only
  assert.match(src, /typeof State !== "undefined"/);
});

test('the second chart loads the tool bars, the switcher and the search through its helper list', () => {
  const dock = read('jh-chart-pro-dock.js');
  for (const n of ['jh-draw-kit', 'jh-chart-switch', 'jh-chart-pro-search']) assert.match(dock, new RegExp('"' + n + '"'));
  const html = read('chart-pro.html');
  assert.doesNotMatch(html, /jh-draw-kit\.js/, 'chart-pro.html itself is not edited');
});

/* ---------------------------------------------------------------- main chart: bottom quick bar */
test('the main chart quick bar only names tools the engine has, and starts with the usual set', () => {
  const eng = read('jh-chart-engine.js');
  const g = eng.slice(eng.indexOf('var GROUPS = ['), eng.indexOf('var INDS = ['));
  const engIds = new Set([...g.matchAll(/\["([a-z0-9]+)","/g)].map((m) => m[1]));
  const c = run('jh-chart-quickbar.js', ctxFor('/index.html'));
  const Q = c.JHChartQuickbar;
  assert.ok(Q.TOOLS.length >= 40);
  Q.TOOLS.forEach((t) => assert.ok(engIds.has(t[0]), 'engine has ' + t[0]));
  assert.deepEqual(Q.favs(), Q.DEF);
  Q.setFavs(['fib', 'nope', 'trend']);
  assert.deepEqual(Q.favs(), ['fib', 'trend']);
  assert.match(Q.clockText(new Date()), /^\d\d:\d\d:\d\d UTC([+-]\d{1,2}(:\d\d)?)?$/);
});

test('the quick bar picks tools through the engine and goes to a date through its own date box', () => {
  let picked = null, gotoVal = null;
  const g = { value: '', onchange() { gotoVal = this.value; } };
  const c = ctxFor('/index.html', { jhSetTool: (t) => { picked = t; return true; } });
  c.document.getElementById = (id) => (id === 'goto' ? g : null);
  run('jh-chart-quickbar.js', c);
  assert.equal(c.JHChartQuickbar.pick('fib'), true);
  assert.equal(picked, 'fib');
  assert.equal(c.JHChartQuickbar.goToDate('2020-03-23'), true);
  assert.equal(gotoVal, '2020-03-23');
});

/* ---------------------------------------------------------------- the switcher */
test('the layout menu names both charts, keeps the symbol and remembers the pick', () => {
  const c = run('jh-chart-switch.js', ctxFor('/chart.html'));
  const W = c.JHChartSwitch;
  assert.equal(W.here(), 'main');
  assert.equal(W.urlFor('pro', 'NVDA'), '/chart-pro.html?s=NVDA');
  assert.equal(W.urlFor('main', 'FRED:DGS10'), '/chart.html?s=FRED%3ADGS10');
  assert.equal(W.saved(), '');
  W.save('pro');
  assert.equal(c.__store['jh-chart-layout'], 'pro');
  // only a bare /chart.html follows the saved pick
  assert.equal(W.startsOnSecond({ pathname: '/chart.html', search: '', hash: '' }, 'pro'), true);
  assert.equal(W.startsOnSecond({ pathname: '/chart', search: '', hash: '' }, 'pro'), true);
  assert.equal(W.startsOnSecond({ pathname: '/chart.html', search: '?s=SPY', hash: '' }, 'pro'), false);
  assert.equal(W.startsOnSecond({ pathname: '/chart.html', search: '', hash: '#x' }, 'pro'), false);
  assert.equal(W.startsOnSecond({ pathname: '/chart-pro.html', search: '', hash: '' }, 'main'), false);
  assert.equal(W.startsOnSecond({ pathname: '/chart.html', search: '', hash: '' }, 'main'), false);
});

test('"Second chart" opens the second chart window over the main chart; inside it "Main chart" closes the window', () => {
  // main chart with the VIP second chart window: no page change, the main chart stays loaded (desktop app home tab too)
  let opened = 0, closed = 0;
  const a = ctxFor('/chart.html', { jhSecondChart: { open() { opened++; }, close() { closed++; } } });
  run('jh-chart-switch.js', a);
  assert.equal(a.JHChartSwitch.go('pro'), 'window');
  assert.equal(opened, 1);
  assert.equal(a.location.href, '/chart.html');
  // chart-pro inside that window: Main chart closes it
  const parent = { jhSecondChart: { open() {}, close() { closed++; } } };
  const b = ctxFor('/chart-pro.html', { parent });
  run('jh-chart-switch.js', b);
  assert.equal(b.JHChartSwitch.host(), parent);
  assert.equal(b.JHChartSwitch.go('main'), 'close');
  assert.equal(closed, 1);
  // chart-pro on its own: Main chart goes to the main chart on the same symbol
  const c = ctxFor('/chart-pro.html');
  c.location.search = '?s=NVDA';
  run('jh-chart-switch.js', c);
  assert.equal(c.JHChartSwitch.host(), null);
  assert.equal(c.JHChartSwitch.go('main'), 'go');
  assert.equal(c.location.href, '/chart.html?s=NVDA');
  assert.equal(c.JHChartSwitch.go('pro'), '');
});

test('nothing jumps to another page at load, whatever chart was picked', () => {
  const a = ctxFor('/chart.html'); a.__store['jh-chart-layout'] = 'pro';
  run('jh-chart-switch.js', a);
  assert.equal(a.__replaced, undefined);
  const b = ctxFor('/chart-pro.html'); b.__store['jh-chart-layout'] = 'main';
  run('jh-chart-switch.js', b);
  assert.equal(b.__replaced, undefined);
  assert.equal(b.JHChartSwitch.here(), 'pro');
});

test('the main chart loads the switcher early, and the quick bar, kit and search look after the engine', () => {
  const html = read('chart.html');
  const head = html.slice(0, html.indexOf('</head>'));
  assert.match(head, /<script src="\/jh-chart-switch\.js\?v=[^"]+"><\/script>/);
  for (const f of ['jh-draw-kit', 'jh-chart-quickbar', 'jh-uni-search-look']) assert.match(html, new RegExp('<script src="/' + f + '\\.js\\?v=[^"]+"'));
});

/* ---------------------------------------------------------------- search everything */
test('the second chart draws what it can and sends the rest to the main chart', () => {
  const c = run('jh-chart-pro-search.js', ctxFor('/index.html'));
  const P = c.JHChartProSearch;
  for (const id of ['AAPL', 'BRK.B', '^GSPC', 'BTC-USD', 'ES=F', 'NASDAQ:BTBT', 'FRED:DGS10', 'fred:DGS10', 'eurostat:prc_hicp_manr', 'boj:FM08', 'BASKET:X'])
    assert.equal(P.canPro(id), true, id);
  for (const id of ['lib:coinmetrics/btbtx.ReferenceRateBTC', 'cq:btc/exchange-flows', '', 'file:data/x.json'])
    assert.equal(P.canPro(id), false, id);
  assert.equal(P.mainUrl('lib:a/b'), '/chart.html?s=lib%3Aa%2Fb');
});

test('picks load on the second chart through its own controller', () => {
  const loaded = [], cmp = [];
  const c = ctxFor('/chart-pro.html', { ChartController: { loadTicker: (t) => loaded.push(t) }, CompareController: { add: (t) => cmp.push(t) } });
  c.document.getElementById = () => null;
  run('jh-chart-pro-search.js', c);
  assert.equal(typeof c.jhGoSymbol, 'function');
  c.jhGoSymbol('NVDA', 'chart'); c.jhGoSymbol('FRED:DGS10', 'compare');
  assert.deepEqual(loaded, ['NVDA']); assert.deepEqual(cmp, ['FRED:DGS10']);
  let opened = null; c.open = (u) => { opened = u; };
  c.jhGoSymbol('lib:coinmetrics/x', 'chart');
  assert.equal(opened, '/chart.html?s=lib%3Acoinmetrics%2Fx');
  // inside the main chart's second chart window, it goes to the main chart underneath and the window closes
  const got = []; let shut = 0;
  const d = ctxFor('/chart-pro.html', { parent: { jhGoSymbol: (id, dest) => got.push(id + '>' + dest), jhSecondChart: { close() { shut++; } } } });
  d.document.getElementById = () => null;
  run('jh-chart-pro-search.js', d);
  d.jhGoSymbol('lib:coinmetrics/x', 'chart');
  assert.deepEqual(got, ['lib:coinmetrics/x>chart']); assert.equal(shut, 1);
});

test('every search tab has its own colour and badges take their category colour', () => {
  const c = run('jh-uni-search-look.js', ctxFor('/chart.html'));
  const L = c.JHUniSearchLook;
  const tabs = read('jh-uni-search.js').match(/var TABS = \[([\s\S]*?)\];/)[1];
  const ids = [...tabs.matchAll(/\["([a-z]+)"/g)].map((m) => m[1]);
  assert.ok(ids.length >= 12);
  ids.forEach((t) => assert.match(L.COL[t] || '', /^#[0-9a-f]{6}$/, 'colour for ' + t));
  assert.equal(new Set(Object.values(L.COL)).size, Object.keys(L.COL).length, 'no two tabs share a colour');
  assert.equal(L.badgeCat('STOCK'), 'stocks');
  assert.equal(L.badgeCat('ETF'), 'funds');
  assert.equal(L.badgeCat('CRYPTO'), 'crypto');
  assert.equal(L.badgeCat('SPOT CRYPTO DEFI'), 'crypto');
  assert.equal(L.badgeCat('BOND CORPORATE'), 'bonds');
  assert.equal(L.badgeCat('INDEX'), 'indices');
  assert.equal(L.badgeCat('FUTURES'), 'futures');
  assert.equal(L.badgeCat('ECONOMY'), 'economy');
  // the look is ours: black, fluorescent green, and the search code itself is unchanged
  assert.match(read('jh-uni-search-look.js'), /#39ff14/);
});
