'use strict';
/* His TradingView watchlists as icons on the right side, opposite GO (Khalid, 2026-12-26), and the page behind them. */
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const R = (p) => fs.readFileSync(path.join(__dirname, '..', p), 'utf8');
const CAT = JSON.parse(R('scripts/watch_barometers/catalog.json'));

test('the site and the Windows app draw the same bar', () => {
  assert.equal(R('jh-watch-rail.js'), R('desktop/src/shared/watchrail.js'));
});

test('every list has a place: its group has a sign, and the page knows the group', () => {
  const src = R('jh-watch-rail.js');
  for (const [id] of CAT.groups) assert.match(src, new RegExp('\\b' + id + '\\s*:'), id);
  assert.ok(Object.keys(CAT.lists).length >= 492);
});

test('the chart loads the bar beside its panels, not inside the Windows app, where the app has its own', () => {
  const go = R('jh-chart-bbgo.js');
  assert.match(go, /!window\.jhDesktop && document\.getElementById\("rrail"\)/);
  assert.match(go, /\/jh-watch-rail\.js\?v=/);
  assert.match(go, /id: "WBAR"[^\n]+href: "\/barometers\.html"/);
});

test('the scripts parse and the page asks only for the barometer files', () => {
  for (const f of ['jh-watch-rail.js', 'jh-barometers.js']) new vm.Script(R(f), { filename: f });
  const reads = R('jh-barometers.js').match(/data\/[a-z][a-z0-9/_-]*/g) || [];
  for (const r of reads) assert.match(r, /^data\/(watch-barometers|tv-watchlists)/, r);
});

test('the daily run is one of the timers the spend rules know, and writes only its own files', () => {
  assert.ok(JSON.parse(R('config/cadence-floor.json')).allow_workflows?.some((x) => x.file === 'watch-barometers.yml') || R('config/cadence-floor.json').includes('watch-barometers.yml'));
  assert.match(R('scripts/watch_barometers/store.py'), /assert allowed\(key, bucket\)/);
});

/* his words, 2026-12-26 14:36 UTC: "with the watchlists that say predict at the top of the icons and also i should move icons" */
function rail(saved) {
  const box = { localStorage: { v: saved || null, getItem() { return this.v; }, setItem(k, v) { this.v = v; }, removeItem() { this.v = null; } } };
  box.window = box;
  vm.runInNewContext(R('jh-watch-rail.js').replace('typeof module !== "undefined"', 'false'), box);
  return { W: box.JHWatchRail, box };
}
const DOC = { groups: [['CR', 'Crises'], ['GL', 'Liquidity'], ['RT', 'Rates']], lists: [
  { id: '1', n: 'Black Swan', t: 'SWAN', l: '', g: 'CR', v: 50, vd: 'with' }, { id: '2', n: 'Chile', t: 'CL', l: '', g: 'GL', v: 90, vd: 'before' },
  { id: '3', n: 'Predict Oil', t: 'POIL', l: '', g: 'RT', v: 40, vd: 'none' }, { id: '4', n: 'S&P 500 (PREDICT)', t: 'PSPX', l: '', g: 'CR', v: 10, vd: 'none' },
  { id: '5', n: 'Some shelf', t: 'SHLF', l: '', g: 'GL', v: 55, vd: 'none' }] };
const ids = (W) => Array.from(W.onBar(DOC), (x) => x.id).join('');

test('lists with "predict" in the name come first on the bar and in the panel', () => {
  const { W } = rail();
  assert.equal(ids(W), '3421');
  const h = W.railHtml(DOC, null);
  assert.ok(h.indexOf('data-wr-l="3"') < h.indexOf('data-wr-l="2"') && h.indexOf('data-wr-g="WL"') < h.indexOf('data-wr-l="3"'));
  assert.ok(W.panelRows(DOC, 'ALL', '').indexOf('Predict Oil') < W.panelRows(DOC, 'ALL', '').indexOf('Chile'));
});

test('an icon he moved stays where he put it, also when lists come and go', () => {
  const { W, box } = rail();
  W.arrange(['1', '3', '4', '2'], ['RT', 'CR', 'GL']);
  assert.equal(ids(W), '1342');
  assert.equal(Array.from(W.kinds(DOC), (k) => k[0]).join(), 'RT,CR,GL');
  assert.equal(ids(rail(box.localStorage.v).W), '1342');                       // the next opening reads the same order
  const more = { groups: DOC.groups, lists: DOC.lists.concat([{ id: '6', n: 'A predict list', t: 'NEW', l: '', g: 'RT', v: 1, vd: 'none' }]) };
  assert.equal(Array.from(W.onBar(more), (x) => x.id).join(''), '61342');        // a new one takes its usual place, his order stays
  assert.equal(W.pin(DOC, '5'), true);
  assert.equal(ids(W), '51342');
  assert.equal(W.pin(DOC, '3'), false);
  assert.equal(ids(W), '5142');
  W.usual();
  assert.equal(ids(W), '3421');
});

test('what the first version saved is still read', () => {
  const { W } = rail('{"on":["5"],"off":["1"]}');
  assert.equal(ids(W), '5342');
});

/* his words, 2026-12-27 23:57 UTC: "add a design for my tradingview watchlist just like GO Design also sort tradingview by color tag and that should be the first icons in there" */
const LC = ['Pink list', 'Red list', 'Blue list', 'Cyan list', 'Green list', 'Purple list', 'Orange list'].map((n, i) => ({ id: 'k' + i, n, t: 'L' + i, l: n, g: n === 'Red list' ? 'CR' : 'CO', v: 40, vd: 'with', r: 90 + i, m: 100 + i }));
const DC = { groups: [['CO', 'Your color tags']].concat(DOC.groups), lists: DOC.lists.concat(LC) };
const icons = (W, d) => Array.from(W.icons(d || DC), (x) => x.id).join();
const SEVEN = 'c:red,c:blue,c:green,c:orange,c:purple,c:cyan,c:pink';

test('his seven colors are the first icons, each once, with its tickers counted', () => {
  const { W } = rail();
  assert.equal(icons(W), SEVEN + ',l:3,l:4,l:2,l:1,k:CR,k:GL,k:RT');                 // no second icon for Red among the lists, and no kind made of colors only
  assert.equal(W.icons(DC)[0].n, 101);
  const h = W.railHtml(DC, null), t = W.tilesHtml(DC, 'WL');
  assert.ok(h.indexOf('data-wr-g="WL"') < h.indexOf('data-wr-i="c:red"'));
  assert.match(t, /<span>Red<\/span><em>101<\/em>/);
  assert.equal((t.match(/wr-tile"/g) || []).length, 14);
  assert.match(W.panelRows(DC, 'ALL', ''), /^<div class="wr-r"><button[^>]+data-wr-l="k1"/);
});

test('an order he saved before the colors came stays, behind the colors', () => {
  const { W } = rail('{"on":[],"off":[],"order":["1","3","4","2"],"kinds":["RT","CR","GL"]}');
  assert.equal(icons(W), SEVEN + ',l:1,l:3,l:4,l:2,k:RT,k:CR,k:GL');
});

test('any icon goes anywhere, the order is kept, and the newer copy of two devices stays', () => {
  const { W, box } = rail();
  const all = Array.from(W.icons(DC), (x) => x.id), mine = ['k:GL', 'c:pink'].concat(all.filter((x) => x !== 'k:GL' && x !== 'c:pink'));
  W.settle(mine);
  assert.equal(icons(W), mine.join());
  assert.equal(icons(rail(box.localStorage.v).W), mine.join());
  const p = JSON.parse(box.localStorage.v), b = rail();
  assert.equal(b.W.take(p), true); assert.equal(icons(b.W), mine.join());
  assert.equal(b.W.take(Object.assign({}, p, { all: [], ts: p.ts - 5 })), false); assert.equal(icons(b.W), mine.join());
  W.usual(); assert.equal(icons(W), Array.from(all).join());
});

test('the menu is at the right edge of every page of the site, opposite GO, and its order follows his account', () => {
  const n = R('jh-nav-drawer.js');
  assert.match(n, /watchicons: "jh-watch-pins"/); assert.match(n, /loadToolCats\(\); loadWatchMenu\(\);/); assert.match(n, /class="jhnav-go jhnav-wl" href="\/barometers\.html#wl"/);
  const v = /jh-watch-rail\.js\?v=([\w-]+)/; assert.equal(v.exec(n)[1], v.exec(R('barometers.html'))[1]); assert.equal(v.exec(n)[1], v.exec(R('jh-chart-bbgo.js'))[1]);
});
