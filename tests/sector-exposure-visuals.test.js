'use strict';
// sector-tilt.html + jh-sector-exposure-visuals.js (Khalid, 2026-12-16: "Sector exposure Research needs visuals and
// heatmaps."). Pure helpers checked directly; the module is then driven in a small fake page with a fixture built by the
// engine's own pure logic (tests/fixtures/sector-exposure/make_fixture.py) so every section draws.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const PAGE = fs.readFileSync(path.join(R, 'sector-tilt.html'), 'utf8');
const JS = fs.readFileSync(path.join(R, 'jh-sector-exposure-visuals.js'), 'utf8');
const DOC = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'sector-exposure', 'doc.json.gz'))).toString('utf8'));
const X = require('../jh-sector-exposure-visuals.js');

test('the page hosts the visuals first and keeps its own research and form', () => {
  assert.match(PAGE, /<section id="sx"[^>]*aria-label="Sector heat maps and charts"/);
  assert.match(PAGE, /<script src="\/jh-sector-exposure-visuals\.js\?v=\d{8}[a-z]?" defer><\/script>/);
  assert.ok(PAGE.indexOf('id="sx"') < PAGE.indexOf('data-sector-research="tilt"'));
  assert.match(PAGE, /jh-sector-research\.js\?v=20260921-native1/);
  assert.match(PAGE, /data-sector-exposures/);
  assert.doesNotMatch(JS, /jh-wire|jh-page-ai|interp-kit/);
});

test('S&P 500 first, leaders next, in every sort', () => {
  for (const k of ['q', 'y', 'w', 'd']) {
    const o = X.ordered(DOC.rows, k, -1, 'x');
    assert.equal(o[0].s, 'SPY');
    for (let i = 2; i < o.length; i++) if (o[i].x[k] != null && o[i - 1].x[k] != null) assert.ok(o[i - 1].x[k] >= o[i].x[k]);
    assert.equal(X.ordered(DOC.rows, k, 1, 'r')[0].s, 'SPY');
  }
});

test('treemap fills the box without overlap of area', () => {
  const items = DOC.rows.slice(1).map((r) => ({ v: r.w }));
  const boxes = X.squarify(items, 0, 0, 900, 400);
  assert.equal(boxes.length, items.length);
  const area = boxes.reduce((s, b) => s + b.w * b.h, 0);
  assert.ok(Math.abs(area - 900 * 400) < 1, area);
  for (const b of boxes) assert.ok(b.x >= -1e-6 && b.y >= -1e-6 && b.x + b.w <= 900.001 && b.y + b.h <= 400.001);
});

test('years since 1996 with return, vs S&P 500, change on a year and rank', () => {
  const r = X.yearCells(DOC, 'r');
  assert.equal(r.years[0], '1996');
  assert.equal(r.rows[0].s, 'SPY');
  const c = X.yearCells(DOC, 'c'), xlk = c.rows.find((x) => x.s === 'XLK'), raw = r.rows.find((x) => x.s === 'XLK');
  const i = c.years.indexOf('2010');
  assert.equal(xlk.vals[i], Math.round((raw.vals[i] - raw.vals[i - 1]) * 10) / 10);
  const k = X.yearCells(DOC, 'k'), j = k.years.indexOf('2020');
  const ranks = k.rows.filter((x) => !x.bench).map((x) => x.vals[j]).filter((v) => v != null).sort((a, b) => a - b);
  assert.deepEqual(ranks, ranks.map((_, n) => n + 1));
  assert.ok(X.yearCells(DOC, 'x').rows[0].vals.every((v) => v == null));
});

test('month heat map change on a year is the lead now minus a year before', () => {
  const lead = X.monthSeries(DOC, 'XLF', 'x12'), chg = X.monthSeries(DOC, 'XLF', 'chg');
  const k = DOC.months.length - 1;
  assert.equal(chg[k], Math.round((lead[k] - lead[k - 12]) * 10) / 10);
  assert.equal(lead.length, DOC.months.length);
});

test('exposure: a dollar of SPY-like risk scales with beta and volatility', () => {
  const e = X.exposure(DOC, { XLK: 10000, XLU: -5000 });
  assert.equal(e.net, 5000);
  assert.equal(e.gross, 15000);
  assert.ok(e.beta != null && e.sd1d > 0 && e.sd1d < 15000 * 0.1);
  assert.equal(X.exposure(DOC, {}).sd1d, 0);
});

function fakePage() {
  const els = {};
  function el(id, tag) {
    const e = {
      id, tagName: (tag || 'div').toUpperCase(), innerHTML: '', textContent: '', style: {}, clientWidth: 900, value: '', width: 0, height: 0,
      scrollWidth: 0, scrollLeft: 0, attrs: {}, listeners: {},
      setAttribute(k, v) { this.attrs[k] = v; }, getAttribute(k) { return this.attrs[k] || null; }, removeAttribute(k) { delete this.attrs[k]; },
      addEventListener(t, f) { (this.listeners[t] = this.listeners[t] || []).push(f); }, querySelectorAll() { return []; }, appendChild() {},
      getBoundingClientRect() { return { left: 0, top: 0 }; }, classList: { toggle() {} },
      getContext() { return { scale() {}, clearRect() {}, fillText() {}, fillRect() {}, set font(v) {}, set fillStyle(v) {} }; },
    };
    return e;
  }
  const ids = ['sx', 'sx-read', 'sx-asof', 'sx-tiles', 'sx-grid', 'sx-grid-note', 'sx-tm', 'sx-tm-head', 'sx-rot', 'sx-years', 'sx-years-note',
    'sx-mon-wrap', 'sx-mon-tip', 'sx-mon-note', 'sx-rs-pick', 'sx-rs-head', 'sx-rs', 'sx-corr', 'sx-corr-note', 'sx-risk', 'sx-exp', 'sx-method', 'sx-src'];
  ids.forEach((i) => { els[i] = el(i); });
  els['sx-mon'] = el('sx-mon', 'canvas');
  const inputs = {}; DOC.rows.slice(1).forEach((r) => { inputs[r.s] = { value: r.s === 'XLK' ? '10000' : '0' }; });
  const form = el('form', 'form'); form.elements = inputs;
  const document = {
    readyState: 'complete', head: el('head'), addEventListener() {},
    getElementById: (i) => (i === 'sx-css' ? null : els[i] || null), createElement: (t) => el('x', t),
    querySelector: (q) => (q === '[data-sector-exposures]' ? form : null),
  };
  return { els, document };
}

test('every section draws in a page from the engine fixture', async () => {
  const { els, document } = fakePage();
  const fetched = [];
  const ctx = {
    document, devicePixelRatio: 1, setTimeout, clearTimeout, console, Date, Math, JSON,
    fetch: (u) => { fetched.push(u); return Promise.resolve({ ok: true, json: () => Promise.resolve(DOC) }); },
    addEventListener() {},
  };
  ctx.window = ctx; ctx.globalThis = ctx;
  vm.createContext(ctx);
  vm.runInContext(JS, ctx);
  await new Promise((r) => setTimeout(r, 20));
  assert.ok(fetched[0].startsWith('https://justhodl.ai/data/sector-exposure.json'), fetched[0]);
  assert.equal(els.sx.attrs['data-sx-ready'], '1');
  assert.match(els['sx-read'].textContent, /^S&P 500 /);
  const grid = els['sx-grid'].innerHTML;
  assert.ok(grid.indexOf('data-s="SPY"') > 0 && grid.indexOf('data-s="SPY"') < grid.indexOf('data-s="XL'));
  assert.equal((grid.match(/<tr data-s=/g) || []).length, 12);
  assert.ok((els['sx-tm'].innerHTML.match(/class="sx-box"/g) || []).length >= 11);
  assert.match(els['sx-rot'].innerHTML, /<svg[\s\S]*LEADING[\s\S]*data-rot=/);
  assert.match(els['sx-years'].innerHTML, /'96/);
  assert.match(els['sx-rs'].innerHTML, /<path d="M/);
  assert.match(els['sx-corr'].innerHTML, /<table/);
  assert.match(els['sx-exp'].innerHTML, /S&amp;P 500 equivalent/);
  assert.match(els['sx-method'].innerHTML, /<li>/);
});
