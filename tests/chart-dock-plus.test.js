'use strict';
// Khalid, 2026-12-14 00:22 UTC: "we should keep screen, 1D, 5D, 1M, 3M, 6M, UTD, 1Y, 5Y, , overview, season , Corr . Overview , season,
// corr should be improved to contain more data and when i click on them they should.opne of a new page next to the chart not refer me
// to the righ. Also on the top bars where ages open..if any tab is a chart it should show price and performance. Also remove the lines
// on chart. Leave axis borders"
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const read = (f) => fs.readFileSync(path.join(__dirname, '..', f), 'utf8');
const DP = read('jh-chart-dock-plus.js'), AIDESK = read('jh-chart-ai-desk.js'), ENGINE = read('jh-chart-engine.js'), HTML = read('chart.html');

test('the row under the chart drops Stock Screener, Trading Panel, Strategy Tester, Pine Editor and Hotkeys (Financials came back Dec 14)', () => {
  ['screen', 'trade', 'test', 'notes', 'keys'].forEach((d) => assert.ok(DP.includes('"' + d + '"'), d));
  assert.ok(DP.includes('return "#dtabs>button[data-d=" + d + "]"; }).join(",") + "{display:none!important}"'));
  assert.ok(!/data-d=over\]|data-d=season\]|data-d=corr\]/.test(DP.split('display:none')[0]), 'Overview, Season, Corr stay');
  assert.ok(ENGINE.includes('tabs.innerHTML="<span id=rngbar></span>"'), 'the ranges row is the engine\'s own and stays');
});
test('Overview, Season and Corr open a panel beside the chart, not the right-hand pane', () => {
  assert.ok(DP.includes('var MINE = { over: "Overview", season: "Season", corr: "Corr" }'));
  assert.ok(DP.includes('e.stopPropagation();') && DP.includes('}, true);'), 'captured before the engine\'s own handler');
  assert.ok(DP.includes('doc.querySelector(".row>.main")') && DP.includes('main.parentNode.insertBefore(panel, main.nextSibling)'));
  assert.ok(HTML.includes('class="row"') || HTML.includes("class=row") || /\.row\{display:flex/.test(HTML), 'chart.html has the chart row');
  assert.ok(DP.includes('root.dispatchEvent(new Event("resize"))'), 'the chart narrows to make room');
});
test('the panel works from real daily bars and the published smart money document', () => {
  assert.ok(DP.includes('root.jhKlines(sym, "1d")'));
  assert.ok(ENGINE.includes('window.jhKlines=function(sym, tfId){ return klines(sym, tfId||"1d", true); };'));
  assert.ok(DP.includes('"/data/smart-money-footprints/t/" + encodeURIComponent(t) + ".json"'));
  assert.ok(!/Math\.random/.test(DP), 'no made-up numbers');
});
test('a small loader brings it in', () => {
  assert.ok(/s\.src = "\/jh-chart-dock-plus\.js\?v=\d+";/.test(AIDESK));
});
test('grid lines are off by default, saved choices from before this change are reset once, borders stay', () => {
  assert.ok(ENGINE.includes('layout=1, gridOn=false,'));
  assert.ok(ENGINE.includes('if(lay.gridOn!=null&&lay.gridV===2) gridOn=lay.gridOn;'));
  assert.ok(ENGINE.includes('saveJSON(LAY_KEY,{kindV:3,gridV:2,gridOn:gridOn,'));
  assert.ok(ENGINE.includes('grid:{vertLines:{color:gridOn?p.grid:"transparent"},horzLines:{color:gridOn?(p.gridH||p.grid):"transparent"}}'));
  assert.ok(HTML.includes('&cp=20261214&'));
});

function sandbox() {
  const listeners = {};
  const el = () => ({ style: {}, classList: { add() {}, remove() {}, toggle() {}, contains: () => false }, setAttribute() {}, appendChild() {},
    querySelector: () => null, querySelectorAll: () => [], insertBefore() {} });
  const doc = { createElement: el, head: el(), documentElement: el(), body: { contains: () => false }, getElementById: () => null,
    querySelector: () => null, querySelectorAll: () => [], addEventListener: (k, f) => { listeners[k] = f; } };
  const win = { document: doc, setInterval() {}, fetch: () => Promise.resolve({ ok: false }), Event: function () {}, dispatchEvent() {} };
  win.window = win;
  return { win, listeners };
}
test('the script loads in a page without a chart and does nothing harmful', () => {
  const vm = require('node:vm');
  const { win, listeners } = sandbox();
  vm.runInNewContext(DP, Object.assign(win, { setInterval() {}, fetch: win.fetch }));
  assert.equal(typeof win.jhDockPlus.open, 'function');
  assert.equal(typeof listeners.click, 'function');
  win.jhDockPlus.open('over'); // no .row>.main here: returns quietly
});

test('the side panel opts out of the site re-skin so up and down match the candles', () => {
  const fs = require('node:fs'), path = require('node:path');
  const s = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-dock-plus.js'), 'utf8');
  assert.ok(s.split('\n')[0].includes('jh-reskin-skip'));
  assert.ok(s.includes('var UP = "#089981", DN = "#f23645";'));
  assert.ok(!/#2962ff|#1c1f26|#0a0b0e/i.test(s), 'structural colours already in the site palette');
});

test('beta pairs returns by New York trading day and leaves out stray bars (2026-12-14: AAPL read 0.58 to SPY)', () => {
  const vm = require('node:vm');
  const { win } = sandbox();
  vm.runInNewContext(DP, Object.assign(win, { setInterval() {}, fetch: win.fetch }));
  const A = win.jhDockPlus.api;
  // 300 weekdays at 14:30 UTC (09:30 New York) with returns 1.2 x the fund's, then the stray rows banked files carry
  const fund = [], stock = [];
  let t = Date.UTC(2025, 0, 6, 14, 30) / 1000, pf = 100, ps = 100, n = 0;
  while (fund.length < 300) {
    const wd = new Date(t * 1000).getUTCDay();
    if (wd > 0 && wd < 6) {
      const r = Math.sin(n * 1.7) * 0.01 + Math.cos(n * 0.37) * 0.006; n++;
      pf *= 1 + r; ps *= 1 + 1.2 * r;
      fund.push({ time: t, close: pf }); stock.push({ time: t, close: ps });
    }
    t += 86400;
  }
  const raw = stock.slice();
  raw.push({ time: Date.UTC(2025, 2, 1, 5, 0) / 1000, close: ps * 1.4 });        // a month bar at New York midnight on a Saturday the 1st
  raw.push({ time: Date.UTC(2025, 5, 2, 4, 0) / 1000, close: ps * 0.7 });        // a second bar on a trading day, at midnight
  const ra = A.dailyRets(raw.sort((a, b) => a.time - b.time)), rb = A.dailyRets(fund);
  const keys = Object.keys(rb).sort();
  const [x, y] = A.paired(ra, rb, keys);
  let sxy = 0, syy = 0; const my = A.mean(y), mx = A.mean(x);
  for (let i = 0; i < x.length; i++) { sxy += (x[i] - mx) * (y[i] - my); syy += (y[i] - my) ** 2; }
  assert.equal(x.length, 299);
  assert.ok(Math.abs(sxy / syy - 1.2) < 1e-9, 'beta ' + sxy / syy);
  assert.ok(Math.abs(A.pearson(x, y) - 1) < 1e-9);
  assert.ok(Object.keys(ra).every((k) => /^\d{4}-\d{2}-\d{2}$/.test(k)));
});
