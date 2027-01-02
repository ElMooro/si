'use strict';
// Khalid, 2026-12-17 01:23 UTC: "You added all chart tools to.the second chart but you havent add them to.the main chart".
// The main chart gets the second chart's tool rail (icons, groups, last used tool, zoom), its three extra tools
// (Dot, Smile sticker, Date and price range), every tool in the bottom row's list, and both bars stay on screen.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const crypto = require('node:crypto');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ENGINE = read('jh-chart-engine.js');
const HTML = read('chart.html');

function engineTools() {
  const g = ENGINE.slice(ENGINE.indexOf('var GROUPS = ['), ENGINE.indexOf('var INDS = ['));
  return [...g.matchAll(/\["([a-z0-9]+)","/g)].map((m) => m[1]);
}

/* ------------------------------------------------------------------ a tiny page for the rail */
function node(tag, attrs) {
  const n = {
    tagName: tag.toUpperCase(), attrs: Object.assign({}, attrs || {}), children: [], parentNode: null, className: (attrs && attrs.class) || '',
    style: {}, _html: '', textContent: (attrs && attrs.text) || '', onclick: null, title: '',
    classList: { toggle() {}, add() {}, remove() {}, contains: () => false },
    get id() { return this.attrs.id || ''; }, set id(v) { this.attrs.id = v; },
    getAttribute(k) { return k in this.attrs ? this.attrs[k] : null; }, setAttribute(k, v) { this.attrs[k] = String(v); },
    hasAttribute(k) { return k in this.attrs; },
    set innerHTML(v) { this._html = v; this.textContent = v.replace(/<[^>]+>/g, ''); }, get innerHTML() { return this._html; },
    querySelector(sel) { return this.querySelectorAll(sel)[0] || (sel === 'svg' && /<svg/.test(this._html) ? {} : null); },
    querySelectorAll(sel) {
      const out = [];
      const m = sel.match(/^\[([a-z-]+)(?:="([^"]+)")?\]$/);
      (function walk(p) { p.children.forEach((c) => { if (m && c.hasAttribute(m[1]) && (!m[2] || c.getAttribute(m[1]) === m[2])) out.push(c); walk(c); }); })(this);
      return out;
    },
    appendChild(c) { c.parentNode = this; this.children.push(c); return c; },
    insertBefore(c, ref) { c.parentNode = this; const i = ref ? this.children.indexOf(ref) : -1; if (i < 0) this.children.push(c); else this.children.splice(i, 0, c); return c; },
    addEventListener() {},
    get nextSibling() { const p = this.parentNode; if (!p) return null; return p.children[p.children.indexOf(this) + 1] || null; },
    click() { if (this.onclick) this.onclick({ stopPropagation() {} }); },
  };
  return n;
}
function page() {
  const rail = node('div', { id: 'rail', class: 'rail' });
  const groups = [['cur', 'Cursors'], ['tr', 'Trend'], ['ms', 'Measure'], ['ann', 'Annotate']];
  groups.forEach(([g]) => rail.appendChild(node('button', { 'data-g': g, class: 'gbtn' })));
  ['mag', 'stay', 'lock', 'hide', 'und', 'red', 'clr', 'objb', 'vpb', 'csv'].forEach((id) => rail.appendChild(node('button', { id, class: 'gbtn', text: id === 'mag' ? 'M' : '' })));
  const zp = node('button', { id: 'btn-zp' }), zm = node('button', { id: 'btn-zm' });
  const byId = { rail, 'btn-zp': zp, 'btn-zm': zm };
  rail.children.forEach((c) => { if (c.id) byId[c.id] = c; });
  const store = {};
  const ctx = {
    Math, Date, Object, Array, String, Number, JSON, RegExp, Error, isFinite, parseInt,
    setTimeout: () => 0, clearTimeout() {}, setInterval: () => 0,
    localStorage: { getItem: (k) => (k in store ? store[k] : null), setItem: (k, v) => { store[k] = String(v); } },
    location: { pathname: '/nothing.html' },
    matchMedia: () => ({ matches: true }),
    MutationObserver: function () { return { observe() {} }; },
    Event: function (t) { this.type = t; }, dispatchEvent() {},
    document: {
      readyState: 'complete', head: node('head'), documentElement: node('html'),
      getElementById: (id) => byId[id] || null, createElement: (t) => node(t), querySelector: () => null, addEventListener() {},
    },
  };
  ctx.window = ctx;
  return { ctx, rail, zp, zm, store };
}
function boot(p, tool) {
  const c = p.ctx;
  vm.runInNewContext(read('jh-draw-kit.js'), c);
  vm.runInNewContext(read('jh-chart-quickbar.js'), c);
  // the engine's view of its groups, as jhChartTools() returns it
  const g = ENGINE.slice(ENGINE.indexOf('var GROUPS = ['), ENGINE.indexOf('var INDS = ['));
  c.jhChartTools = () => [...g.matchAll(/\{id:"([a-z]+)",n:"([^"]+)",g:"[^"]*",tools:\[(.*?)\]\}/g)].map((m) => ({
    id: m[1], n: m[2], tools: [...m[3].matchAll(/\["([a-z0-9]+)","[^"]*","([^"]+)"\]/g)].map((t) => [t[1], t[2]]),
  }));
  c.jhGetTool = () => tool;
  c.jhSetTool = (t) => { c.__set = t; return true; };
  vm.runInNewContext(read('jh-chart-railkit.js'), c);
  return c;
}

/* ------------------------------------------------------------------ engine */
test('the engine has the three tools only the second chart had, and every tool the second chart has', () => {
  const ids = engineTools();
  for (const t of ['dot', 'sticker', 'dprange']) assert.ok(ids.includes(t), t);
  // the second chart's tools, by the engine's names (its "arrowc" is the engine's cursor, "ext" extended, and so on)
  const kitToEngine = { cross: 'cross', dot: 'dot', arrowc: 'cursor', eraser: 'eraser', trend: 'trend', ray: 'ray', ext: 'extended', info: 'infoline',
    arrow: 'arrow', hline: 'hline', hray: 'hray', vline: 'vline', crossl: 'crossline', chan: 'channel', reg: 'regtrend', fork: 'pitchfork',
    schiff: 'schiff', fib: 'fib', fibx: 'fibext', ftz: 'fibtz', ffan: 'fibfan', gbox: 'gannbox', rect: 'rect', ell: 'ellipse', circ: 'circle',
    rtop: 'rtop', rbot: 'rbot', resz: 'resz', supz: 'supz', tri: 'triangle', path: 'polyline', text: 'text', note: 'note', plabel: 'pricelbl',
    flag: 'flag', callout: 'callout', sticker: 'sticker', xabcd: 'xabcd', abcd: 'abcd', hs: 'hs', ell5: 'elliott', longp: 'longpos',
    shortp: 'shortpos', prange: 'prange', drange: 'drange', dprange: 'dprange', measure: 'measure', brush: 'brush', hl: 'highlight', zoomt: 'zoom' };
  const c = page().ctx;
  vm.runInNewContext(read('jh-draw-kit.js'), c);
  Object.keys(c.JHDrawKit.TOOLS).forEach((k) => assert.ok(ids.includes(kitToEngine[k]), 'main chart lacks ' + k));
  assert.match(ENGINE, /if\(\/\^\(hline\|vline\|hray\|text\|pricelbl\|note\|flag\|arrowmark\|sticker\|buy\|sell\|avwap\)\$\/\.test\(k\)\) return 1;/);
  assert.match(ENGINE, /if\(k==="cursor"\|\|k==="cross"\|\|k==="dot"\|\|k==="eraser"\) return 0;/);
  assert.match(ENGINE, /if\(tool==="cursor"\|\|tool==="cross"\|\|tool==="dot"\)\{/);
  assert.match(ENGINE, /visible:tool!=="dot", labelVisible:true/, 'the dot cursor hides the crosshair lines, keeps the axis labels');
  assert.match(ENGINE, /else if\(k==="sticker" && pts\[0\]\)/);
  assert.match(ENGINE, /else if\(k==="dprange" && pts\.length>=2/);
  assert.match(ENGINE, /window\.jhGetTool=function\(\)\{ return tool; \};/);
  assert.match(ENGINE, /window\.jhChartTools=function\(\)/);
});

/* ------------------------------------------------------------------ quick bar */
test('the bottom row lists every engine tool with a drawn icon, and keeps the usual quick set', () => {
  const p = page(), c = boot(p, 'cursor');
  const Q = c.JHChartQuickbar, I = c.JHDrawKit.ICONS;
  assert.deepEqual(JSON.parse(JSON.stringify(Q.TOOLS.map((t) => t[0]).sort())), engineTools().slice().sort());
  Q.TOOLS.forEach((t) => assert.match(I[t[2]] || '', /^<svg/, 'icon for ' + t[0]));
  assert.deepEqual(JSON.stringify(Q.favs()), JSON.stringify(Q.DEF));
  assert.equal(typeof Q.sync, 'function');
});

/* ------------------------------------------------------------------ rail */
test('the rail shows icons: each group its tool in use or last used, the toggles, and zoom in / out', () => {
  const p = page(), c = boot(p, 'fib');
  p.store['jh-rail-last'] = JSON.stringify({ ms: 'dprange' });
  assert.equal(c.JHChartRailkit.decorate(), true);
  const byG = {}; p.rail.children.forEach((b) => { if (b.hasAttribute('data-g')) byG[b.getAttribute('data-g')] = b; });
  assert.equal(byG.cur.getAttribute('data-rk'), 'cursor');
  assert.equal(byG.tr.getAttribute('data-rk'), 'trend');       // first of its group
  assert.equal(byG.ms.getAttribute('data-rk'), 'dprange');     // last used
  Object.values(byG).forEach((b) => assert.match(b.innerHTML, /^<svg[\s\S]*<i class="more"><\/i>$/));
  assert.match(byG.ms.title, /^Date and price range · Measure/);
  ['mag', 'stay', 'lock', 'hide', 'und', 'red', 'clr', 'objb', 'vpb', 'csv'].forEach((id) => assert.match(p.ctx.document.getElementById(id).innerHTML, /^<svg/, id));
  const zin = p.rail.children.find((b) => b.getAttribute('data-rk-zoom') === 'in'), zout = p.rail.children.find((b) => b.getAttribute('data-rk-zoom') === 'out');
  assert.ok(zin && zout, 'zoom buttons');
  assert.ok(p.rail.children.indexOf(zin) === p.rail.children.indexOf(p.ctx.document.getElementById('hide')) + 1, 'zoom sits under Hide');
  let pressed = '';
  p.zp.onclick = () => { pressed = 'in'; }; p.zm.onclick = () => { pressed = 'out'; };
  zin.onclick({ stopPropagation() {} }); assert.equal(pressed, 'in');
  zout.onclick({ stopPropagation() {} }); assert.equal(pressed, 'out');
  // a second pass (the engine redraws the rail on every tool change) adds no second pair
  c.JHChartRailkit.decorate();
  assert.equal(p.rail.children.filter((b) => b.hasAttribute('data-rk-zoom')).length, 2);
});

test('the rail and the bottom row hide until hover; the phone shows them from the tab; the top bars still hide', () => {
  const ah = read('jh-chart-autohide.js');
  assert.match(ah, /park\(el\("rail"\), sheets\.left\);/, 'the drawing rail waits at the left edge');
  assert.match(ah, /park\(el\("dock"\), sheets\.bot\);/, 'the bottom row waits at the bottom edge');
  assert.match(ah, /TOP_IDS\.forEach\(function \(id\) \{ park\(el\(id\), sheets\.top\); \}\);/);
  const rk = read('jh-chart-railkit.js');
  const css = [...rk.matchAll(/^\s*"([^"]*)"\s*(?:\+|;)\s*(?:\/\/.*)?$/gm)].map((m) => m[1]).join('');
  assert.match(css, /html\.jhrk-tools #app:not\(\.chart-only\) #rail\.rail\{display:flex!important\}/);
  assert.match(css, /html\.jhrk-tools #app #dock\{display:block!important\}/);
  assert.ok(!/@media\(max-width:720px\)\{#app:not\(\.chart-only\) #rail\.rail\{display:flex/.test(css), 'the phone no longer forces the rail on');
  assert.match(rk, /b\.id = "jhrk-tab"/);
  assert.match(HTML, /<script src="\/jh-chart-quickbar\.js\?v=20261217"><\/script>\n<script src="\/jh-chart-railkit\.js\?v=20261217"><\/script>/);
  assert.match(HTML, /<script src="\/jh-draw-kit\.js\?v=20261217"><\/script>/);
  assert.match(HTML, /<script src="\/jh-chart-autohide\.js\?v=20261217-ah3"><\/script>/);
  assert.match(HTML, /&vax=20261216&rk=20261217&(?:dpro=20261217&)?(?:tq=20261217&)?(?:dund=20261217&)?(?:rgy=20261217&)?(?:six=20261218&)?fit=/);   // Dec 17 drawing tools key follows (tests/chart-draw-pro.test.js)
});

test('the ledger takes this layer off first: engine and chart.html return to the files before it', () => {
  const L = require('./fixtures/chart-main-tools/pairs.json');
  for (const f of ['chart.html', 'jh-chart-engine.js']) {
    const under = ledger.peelDrawPro(ledger.peelTabLive(read(f), f), f);   // Dec 17 drawing tools + tab quotes layers sit on top (tests/chart-draw-pro.test.js)
    assert.equal(sha(under), L[f].after, f);
    assert.equal(sha(ledger.peelMainTools(read(f), f)), L[f].before, f);
  }
});
