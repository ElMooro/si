'use strict';
// Khalid, 2026-12-13: "make sure all bloomberg commands have engine and charts and data behind them so when i click them
// they open." Commands and chart desks whose old page stopped updating now open a live page.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const root = path.join(__dirname, '..');
const goSrc = fs.readFileSync(path.join(root, 'jh-chart-bbgo.js'), 'utf8');

function load(withWorkspace) {
  const calls = [];
  const ov = { className: '', innerHTML: '', onclick: null };
  const ctx = {
    document: { readyState: 'complete', addEventListener() {}, getElementById(id) { return id === 'ws-overlay' ? ov : null; } },
    location: { search: '', href: '' },
    URLSearchParams,
  };
  ctx.window = ctx;
  if (withWorkspace) ctx.jhOpenWorkspace = function (kind) { calls.push(kind); };
  vm.createContext(ctx);
  vm.runInContext(goSrc, ctx);
  return { ctx, calls, ov };
}

test('the stale desks open live pages; every other desk still goes to the chart rail', () => {
  const { ctx, calls, ov } = load(true);
  ctx.jhOpenWorkspace('dark');
  assert.match(ov.innerHTML, /\/institutional-money\.html\?tab=dark/);
  ctx.jhOpenWorkspace('act');
  assert.match(ov.innerHTML, /\/institutional-money\.html\?tab=stakes/);
  ctx.jhOpenWorkspace('wei');
  assert.match(ov.innerHTML, /\/world-indices\.html/);
  assert.deepEqual(calls, []);
  ctx.jhOpenWorkspace('bonds');
  assert.deepEqual(calls, ['bonds']);
  assert.ok(ctx.jhOpenWorkspace.__jhReroute, 'wrapped once');
});

test('every reroute target exists and the commands point at live pages', () => {
  const { ctx } = load(false);
  const go = ctx.jhBbGo;
  for (const [k, v] of Object.entries(go.reroute)) assert.ok(fs.existsSync(path.join(root, v[0].split('?')[0])), k);
  const by = Object.fromEntries(go.catalog().map((f) => [f.id, f]));
  assert.equal(by['13D'].href, '/institutional-money.html?tab=stakes');
  assert.equal(by.DARK.href, '/institutional-money.html?tab=dark');
  assert.equal(by.WEI.href, '/world-indices.html');
  assert.equal(by.MOST.href, '/movers.html');
  assert.equal(by.OUTL.href, '/return-outlook.html');
  for (const id of ['TOP', 'N', 'NL']) assert.equal(by[id].href, '/news-tape.html', id);
  for (const f of go.catalog()) if (f.href) assert.ok(fs.existsSync(path.join(root, f.href.split(/[?#]/)[0])), f.id + ' ' + f.href);
});
