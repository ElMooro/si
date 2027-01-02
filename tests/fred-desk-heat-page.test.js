'use strict';
// securities-held-outright.html + ice-bofa-indices.html heat maps (Khalid, 2026-12-16: "add a heatmap to it and add it to
// bloomberg go", "Same for ice boa"). Pure helpers checked directly; the module is then mounted in a small fake desk page
// with documents built by the engine's own pure logic (tests/fixtures/fred-desk-heat/make_fixture.py) so every part draws.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const zlib = require('node:zlib');

const R = path.join(__dirname, '..');
const JS = fs.readFileSync(path.join(R, 'jh-fred-heat.js'), 'utf8');
const load = (n) => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', 'fred-desk-heat', n + '.json.gz'))).toString('utf8'));
const SOMA = load('soma'), BOFA = load('bofa');
const X = require('../jh-fred-heat.js');

test('both desk pages load the module after the desk boots, and the generator knows it', () => {
  for (const [file, kind] of [['securities-held-outright.html', 'soma'], ['ice-bofa-indices.html', 'bofa']]) {
    const page = fs.readFileSync(path.join(R, file), 'utf8');
    assert.match(page, /<script src="\/jh-fred-heat\.js\?v=\d{8}[a-z]?"><\/script>/, file);
    assert.ok(page.indexOf("JH_WS.boot('" + kind + "');") < page.indexOf("JHFredHeat.mount(window, '" + kind + "')"), file);
  }
  const gen = fs.readFileSync(path.join(R, 'scripts', 'build_workspaces.py'), 'utf8');
  assert.match(gen, /"soma": \('<script src="\/jh-fred-heat\.js/);
  assert.match(gen, /"bofa": \('<script src="\/jh-fred-heat\.js/);
});

test('totals and US Corporate come first, each group under its heading', () => {
  const g = X.grouped(SOMA);
  assert.equal(g[0].head, 'The totals');
  assert.equal(g[1].id, 'WSHOSHO');
  const b = X.grouped(BOFA);
  assert.equal(b[1].n, 'US Corporate');
  assert.equal(b.filter((r) => r.head).length, 4);
  assert.equal(b.filter((r) => !r.head).length, 48);
});

test('change on a year and the year grid', () => {
  const y = X.yoy([['2020-01', 100], ['2020-06', 110], ['2021-01', 120]]);
  assert.deepEqual(y.map((r) => r[1]), [null, null, 20]);
  const m = X.yearMatrix(SOMA, 'soma', 'pct');
  assert.equal(m.years[0], '1996');
  const tot = m.rows.find((r) => r.id === 'WSHOSHO'), raw = SOMA.rows[0].years;
  const i = m.years.indexOf('2021');
  assert.equal(tot.vals[i], raw['2021'][1]);
  const acc = X.yearMatrix(SOMA, 'soma', 'acc').rows.find((r) => r.id === 'WSHOSHO');
  assert.equal(acc.vals[i], Math.round((raw['2021'][1] - raw['2020'][1]) * 10) / 10);
  const b = X.yearMatrix(BOFA, 'bofa', 'acc').rows.find((r) => r.id === 'BAMLC0A0CM'), by = BOFA.rows[0].years;
  const j = X.yearMatrix(BOFA, 'bofa', 'acc').years.indexOf('2010');
  assert.equal(b.vals[j], by['2010'].oas_chg - by['2009'].oas_chg);
  const w = X.weekMatrix(SOMA);
  assert.equal(w.dates.length, 26);
  const s = X.shareSeries(SOMA, SOMA.parts.map((p) => p.id)), k = s.months.length - 1;
  const sum = SOMA.parts.reduce((t, p) => t + (s.share[p.id][k] || 0), 0);
  assert.ok(Math.abs(sum - 100) < 1e-6, sum);
});

function fakePage() {
  const els = {};
  const ctx2d = new Proxy({}, { get: (t, k) => (k in t ? t[k] : () => {}), set: (t, k, v) => { t[k] = v; return true; } });
  function el(id, tag) {
    const e = {
      id, tagName: (tag || 'div').toUpperCase(), style: {}, clientWidth: 900, hidden: false, attrs: {}, children: [], parentNode: null, _html: '',
      classList: { add() {}, toggle() {} },
      get firstChild() { return this.children[0] || null; },
      set innerHTML(v) { this._html = v; (String(v).match(/id="([^"]+)"/g) || []).forEach((m) => { const i = m.slice(4, -1); const c = el(i, /canvas/.test(i) || /^fh-(dc|mix|mat|stress|pc)$/.test(i) ? 'canvas' : 'div'); c.parentNode = { clientWidth: 900 }; els[i] = c; }); },
      get innerHTML() { return this._html; },
      setAttribute(k, v) { this.attrs[k] = v; }, getAttribute(k) { return this.attrs[k] == null ? null : this.attrs[k]; },
      addEventListener(t, f) { (this._ls = this._ls || {})[t] = f; }, appendChild(c) { this.children.push(c); c.parentNode = this; },
      insertBefore(c, ref) { this.children = this.children.filter((x) => x !== c); const i = this.children.indexOf(ref); if (i < 0) this.children.push(c); else this.children.splice(i, 0, c); c.parentNode = this; },
      querySelector(q) { return els[q.replace(/^#/, '')] || null; }, querySelectorAll() { return []; },
      getBoundingClientRect() { return { left: 0, top: 0 }; }, getContext() { return ctx2d; }, scrollIntoView() {},
    };
    return e;
  }
  const body = el('macro-body'); body.children.push(el('card-1')); body.scrollTop = 40;
  const content = el('content');
  const document = {
    head: el('head'),
    getElementById: (i) => (i === 'macro-body' ? body : els[i] && els[i].id === i && i !== 'fh-style' && i !== 'fh' ? els[i] : (i === 'fh' ? null : null)),
    querySelector: (q) => (q === '#macro-modal .heatmap-content' ? content : null),
    createElement: (t) => el('x', t),
  };
  return { els, document, body };
}

for (const [kind, DOC, first, n] of [['soma', SOMA, 'WSHOSHO', SOMA.rows.length], ['bofa', BOFA, 'BAMLC0A0CM', 48]]) {
  test(kind + ': the heat map mounts first in the desk and every part draws', async () => {
    const { els, document, body } = fakePage();
    const fetched = [];
    const ctx = {
      document, devicePixelRatio: 1, setTimeout, clearTimeout, console, Date, Math, JSON,
      fetch: (u) => { fetched.push(u); return Promise.resolve({ ok: true, json: () => Promise.resolve(JSON.parse(JSON.stringify(DOC))) }); },
      addEventListener() {}, location: { hash: '#fh' },
    };
    ctx.window = ctx; ctx.globalThis = ctx;
    vm.createContext(ctx);
    vm.runInContext(JS, ctx);
    const host = ctx.JHFredHeat.mount(ctx, kind);
    assert.ok(host && body.firstChild === host, 'first in the desk');
    await new Promise((r) => setTimeout(r, 20));
    assert.ok(fetched[0].startsWith('https://justhodl.ai/data/' + kind + '-heat.json'), fetched[0]);
    assert.equal(host.attrs['data-fh-ready'], '1');
    assert.equal(host.attrs['data-fh-rows'], String(n));
    assert.equal(body.scrollTop, 0, '#fh scrolls to the heat map');
    const grid = els['fh-grid'].innerHTML;
    const rows = grid.match(/<tr data-k="([^"]+)"/g) || [];
    assert.equal(rows.length, n);
    assert.equal(rows[0], '<tr data-k="' + first + '"');
    assert.match(els['fh-tiles'].innerHTML, /fh-tile/);
    assert.match(els['fh-yr'].innerHTML, /<th>1996<\/th>|<th>1997<\/th>/);
    assert.ok(els['fh-dh'].textContent.length > 10);
    if (kind === 'soma') {
      assert.match(els['fh-wk'].innerHTML, /<td style/);
      assert.match(els['fh-ep'].innerHTML, /buying|shrinking/);
      assert.match(els['fh-mixk'].innerHTML, /Bills/);
    } else {
      assert.match(els['fh-pairs'].innerHTML, /High yield over investment grade/);
      assert.match(grid, /Rank, all/);
    }
  });
}

// 2026-12-17, Khalid: "Add percent change from a year ago to all charts in my system including the visuals in the Fed
// securities held outright". Every canvas on both desks gets a Level / year-ago switch.
test('change from the same month a year earlier: percent over a base above zero, points otherwise', () => {
  const m = ['2020-01', '2020-02', '2021-01', '2021-02'];
  assert.deepEqual(X.ago(m, [100, 0, 120, 5], 'pct'), [null, null, 20, null]);
  assert.deepEqual(X.ago(m, [2.5, -1, 4, 1.5], 'pts'), [null, null, 1.5, 2.5]);
});

for (const [kind, DOC, views] of [['soma', SOMA, { dc: ['fh-dvb', 'yoy'], mix: ['fh-mixb', 'yoy'], mat: ['fh-matb', 'yoy'] }],
  ['bofa', BOFA, { dc: ['fh-dvb', 'bp', 'pct'], st: ['fh-svb', 'yoy'], pc: ['fh-pvb', 'bp', 'pct'] }]]) {
  test(kind + ': every chart has a year-ago view and each one draws', async () => {
    const { els, document } = fakePage();
    const ctx = { document, devicePixelRatio: 1, setTimeout, clearTimeout, console, Date, Math, JSON,
      fetch: () => Promise.resolve({ ok: true, json: () => Promise.resolve(JSON.parse(JSON.stringify(DOC))) }), addEventListener() {}, location: { hash: '' } };
    ctx.window = ctx; ctx.globalThis = ctx; vm.createContext(ctx); vm.runInContext(JS, ctx);
    const host = ctx.JHFredHeat.mount(ctx, kind);
    await new Promise((r) => setTimeout(r, 20));
    const click = host._ls && host._ls.click;
    assert.ok(click, 'one click handler on the section');
    for (const [k, list] of Object.entries(views)) {
      const [bar, ...modes] = list;
      assert.match(els[bar].innerHTML, new RegExp('data-vw="' + k + ':lvl|data-vw="' + k + ':rank'), bar);
      for (const md of modes) {
        assert.match(els[bar].innerHTML, new RegExp('data-vw="' + k + ':' + md + '"'), bar + ' ' + md);
        const btn = { getAttribute: () => k + ':' + md };
        click({ target: { closest: (q) => (q === 'button[data-vw]' ? btn : null) } });
        assert.match(els[bar].innerHTML, new RegExp('data-vw="' + k + ':' + md + '" class="on"'), bar + ' now on ' + md);
      }
    }
    if (kind === 'soma') {
      assert.match(els['fh-dh'].textContent, /percent change from a year ago/);
      assert.match(els['fh-mixk'].innerHTML, /pts/);
    } else {
      assert.match(els['fh-sh'].textContent, /same month a year earlier/);
      assert.match(els['fh-phv'].textContent, /percent change from a year ago/);
    }
  });
}
