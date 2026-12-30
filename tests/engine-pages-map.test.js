'use strict';
// 2026-12-11 (Khalid: "check all data generated be engine is viewable and available in engine feont page"):
// jh-engine-pages.js lists, for every engine page, the documents its engines write; jh-engine-data.js draws them.
const test = require('node:test'), assert = require('node:assert'), fs = require('fs'), path = require('path'), vm = require('vm');
const R = path.join(__dirname, '..'), SRC = fs.readFileSync(path.join(R, 'jh-engine-pages.js'), 'utf8');
function run(pathname, extra) {
  const added = [], w = Object.assign({ location: { pathname } }, extra || {});
  const d = { readyState: 'complete', addEventListener() {}, querySelector: () => null,
    createElement: () => ({}), head: { appendChild: (s) => added.push(s) } };
  vm.runInNewContext(SRC, { window: w, document: d });
  return { w, added };
}
test('the map is ASCII and every row is [document, engine, hidden, fields, KB]', () => {
  assert.equal([...SRC].findIndex((c) => c.charCodeAt(0) > 127), -1);
  const M = JSON.parse(SRC.match(/var M = (\{.*\});\n/)[1]);
  assert.ok(Object.keys(M).length > 300);
  for (const [route, rows] of Object.entries(M)) {
    assert.match(route, /^[a-z0-9_\/.-]+\.html$/);
    for (const r of rows) {
      assert.equal(r.length, 5); assert.equal(typeof r[0], 'string'); assert.match(r[1], /^[a-z0-9-]+$/);
      assert.ok(r[2] >= 0 && r[2] <= r[3] && r[4] >= 0, route + ' ' + r[0]);
    }
  }
  // left to their own builders: the Khalid pages (his 2026-09-04 directive), the chart, the home page and the engine browsers
  for (const r of ['khalid.html', 'khalidrisk.html', 'index.html', 'chart.html', 'workspace.html', 'engines.html']) assert.ok(!M[r], r);
  // pages that already mount the engine-data kit by hand keep their own section
  for (const r of ['why.html', 'insiders.html', 'plumbing.html']) assert.ok(!M[r], r);
});
test('a listed page loads the kit once; an unlisted page does nothing', () => {
  // 2026-12-11 (Khalid: "add the functions percent change, yearly percentage change to every chart"):
  // every page also gets jh-chart-modes.js once; the engine-data kit only on listed pages.
  const kit = (r) => r.added.filter((s) => /^\/jh-engine-data\.js\?v=/.test(s.src));
  const modes = (r) => r.added.filter((s) => /^\/jh-chart-modes\.js\?v=/.test(s.src));
  const a = run('/yield-curve.html');
  assert.ok(Array.isArray(a.w.__jhEnginePages) && a.w.__jhEnginePages.length > 0);
  // 2026-12-12 (Khalid: "Always i wabt the leaders at the top of tables and sp500 at top in every data sorted out"):
  // every page also gets jh-leaders-first.js once.
  const lf = (r) => r.added.filter((s) => /^\/jh-leaders-first\.js\?v=/.test(s.src));
  // 2026-12-12 (Khalid: "make sure it goes at least back to 1996 and add year change to detect trends reversal"):
  // every page also gets jh-long-history.js once; it draws only on the pages its own map names.
  const lh = (r) => r.added.filter((s) => /^\/jh-long-history\.js\?v=/.test(s.src));
  assert.equal(kit(a).length, 1); assert.equal(modes(a).length, 1); assert.equal(lf(a).length, 1); assert.equal(lh(a).length, 1);
  // 2026-12-13 (Khalid: "Keep working on both"): every page also gets jh-top-chart.js once; it draws only on the table pages it lists.
  const tc = (r) => r.added.filter((s) => /^\/jh-top-chart\.js\?v=/.test(s.src));
  assert.equal(tc(a).length, 1);
  // 2026-12-23 (Khalid: "think very deeply of the best visuals you need to implement"): every page also gets
  // jh-engine-view.js once; it draws only on the pages its own map names.
  const ev = (r) => r.added.filter((s) => /^\/jh-engine-view\.js\?v=/.test(s.src));
  assert.equal(ev(a).length, 1);
  // 2026-12-30 (Khalid: "Keep adding all the features from Bloomberg that my system dont have yet"): every page also gets
  // jh-table-export.js once (every table to a spreadsheet).
  const tx = (r) => r.added.filter((s) => /^\/jh-table-export\.js\?v=/.test(s.src));
  assert.equal(tx(a).length, 1); assert.equal(a.added.length, 7);
  assert.equal(tx(run('/yield-curve.html', { __jhTableExportHook: 1 })).length, 0, 'a page that already loads the export does not load it twice');
  assert.equal(ev(run('/yield-curve.html', { __jhEngineViewHook: 1 })).length, 0, 'a page that already loads the picture does not load it twice');
  const b = run('/no-such-page.html');
  assert.equal(b.w.__jhEnginePages, undefined); assert.equal(kit(b).length, 0); assert.equal(modes(b).length, 1); assert.equal(lf(b).length, 1);
  const c = run('/crypto/');
  assert.ok(c.w.__jhEnginePages, 'a folder page resolves to its index.html');
  let called = 0; const e = run('/yield-curve.html', { JHEngineData: { auto: () => called++ } });
  assert.equal(called, 1); assert.equal(kit(e).length, 0);
  const f = run('/yield-curve.html', { __jhChartModesHook: 1 });
  assert.equal(modes(f).length, 0, 'a page that already loads the chart views does not load them twice');
  const g = run('/yield-curve.html', { __jhLeadersFirstHook: 1 });
  assert.equal(lf(g).length, 0, 'a page that already loads the table order does not load it twice');
  const h = run('/yield-curve.html', { __jhLongHistoryHook: 1 });
  assert.equal(lh(h).length, 0, 'a page that already loads the long view does not load it twice');
  const k = run('/yield-curve.html', { __jhTopChartHook: 1 });
  assert.equal(tc(k).length, 0, 'a page that already loads the top chart does not load it twice');
});
