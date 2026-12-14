'use strict';
// Khalid 2026-12-13: "Put all the tabs and pages that are on top of chart to the side tab under TOP.
// Only leave the chart ones as time framea , indicators etc"
// jh-chart-desk-side.js moves every desk button (#tfbar .wsdesk) and the Data / Pro page links into a side panel
// opened from a "TOP" tab at the top of the left drawing rail. It is loaded by jh-chart-ai-desk.js, so the byte-ledgered
// files (jh-chart-engine.js, jh-chart-tvrail.js, chart.html) stay as they are.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const SIDE = fs.readFileSync(path.join(R, 'jh-chart-desk-side.js'), 'utf8');
const AIDESK = fs.readFileSync(path.join(R, 'jh-chart-ai-desk.js'), 'utf8');
const ENGINE = fs.readFileSync(path.join(R, 'jh-chart-engine.js'), 'utf8');
const HTML = fs.readFileSync(path.join(R, 'chart.html'), 'utf8');

const engineDesks = () => {
  const ids = [];
  const re = /<button class='wsico wsdesk' id=(btn-[a-z0-9]+) /g;
  let m;
  while ((m = re.exec(ENGINE))) ids.push(m[1]);
  return ids;
};

test('both scripts parse', () => {
  new vm.Script(SIDE, { filename: 'jh-chart-desk-side.js' });
  new vm.Script(AIDESK, { filename: 'jh-chart-ai-desk.js' });
});

test('jh-chart-ai-desk.js loads the side panel once, and chart.html still loads jh-chart-ai-desk.js', () => {
  assert.match(AIDESK, /s\.src = "\/jh-chart-desk-side\.js\?v=\d+";/);
  assert.match(AIDESK, /__jhDeskSideBoot/);
  assert.match(HTML, /<script src="\/jh-chart-ai-desk\.js\?v=1"><\/script>/);
  assert.match(AIDESK, /s\.src = "\/jh-chart-sd-ui\.js\?v=5";/, 'the demand/supply loader stays');
});

test('every icon moves (Khalid 18:26 UTC: "Put all the icons ... under TOP"), the marks in their own group', () => {
  assert.match(SIDE, /var KEEP_ON_TOP = \{\};/);
  assert.match(SIDE, /\["Marks on this chart", \["btn-acc", "btn-bot", "btn-dist"\]\]/);
  assert.match(SIDE, /bar\.querySelectorAll\("\.wsdesk"\)/, 'moves every .wsdesk the engine draws, listed or not');
  assert.match(SIDE, /"More desks"/, 'unlisted desks land in More desks');
});

test('every grouped id is a real desk button, and none is listed twice', () => {
  const real = new Set(engineDesks());
  assert.ok(real.size >= 60, 'engine still draws its desk buttons (' + real.size + ')');
  const listed = (SIDE.match(/var GROUPS = \[([\s\S]*?)\n  \];/) || [])[1] || '';
  const ids = listed.match(/btn-[a-z0-9]+/g) || [];
  assert.ok(ids.length >= 60);
  const seen = new Set();
  for (const id of ids) {
    assert.ok(real.has(id), id + ' is not a desk button in jh-chart-engine.js');
    assert.ok(!seen.has(id), id + ' listed twice');
    seen.add(id);
  }
});

test('the page links on top move too, and the panel is reachable on a phone', () => {
  assert.match(SIDE, /el\("chart-data-sources"\)/);
  assert.match(SIDE, /querySelector\("a\.tab\.pro"\)/);
  assert.match(SIDE, /id = "btn-desks-rail"/);
  assert.match(SIDE, /rail\.insertBefore\(b, rail\.firstChild\)/, 'TOP is the first side tab');
  assert.match(SIDE, /var rail = el\("rail"\);\n    if \(!rail \|\| el\("btn-desks-rail"\)\) return;/, 'TOP sits on the left rail');
  assert.match(SIDE, /#jh-ds\{position:fixed;top:0;left:0;/, 'the panel opens on the left');
  assert.match(SIDE, /observed\.rail = r;/, 'the tab comes back after the engine redraws the rail');
  assert.match(SIDE, /id = "btn-desks-top"/);
  assert.match(SIDE, /@media\(max-width:720px\)\{#btn-desks-top\{display:inline-flex\}/);
});

test('buttons are moved, never re-created, so the engine click handlers stay bound', () => {
  assert.doesNotMatch(SIDE, /cloneNode/);
  assert.doesNotMatch(SIDE, /\.onclick\s*=\s*null/);
  assert.match(SIDE, /new MutationObserver/);
  assert.match(SIDE, /doc\.body\.appendChild\(panel\)/, 'panel after #tfbar so getElementById finds the fresh copy');
});

test('every entry in the TOP panel carries an orange colour tag', () => {
  assert.match(SIDE, /var ORANGE = "#ff8f1f";/);
  assert.equal((SIDE.match(/setAttribute\("data-tag", "orange"\)/g) || []).length, 4, 'grouped, More, Pages and Spreads slots');
  assert.match(SIDE, /\.ds-slot>button::before,#jh-ds \.ds-slot>a::before\{[^"]*background:" \+ ORANGE/);
});

test('GO bar, Compare, Replay, Demand, Supply, Alert, Snapshot, quick search and go-to-date leave the top bar, hidden not deleted', () => {
  const side = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-desk-side.js'), 'utf8');
  const engine = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-engine.js'), 'utf8');
  for (const id of ['goyell', 'btn-go', 'btn-cmp', 'btn-rep', 'btn-al', 'btn-shot', 'btn-cmd', 'goto']) {
    assert.ok(engine.includes('id=' + id), id + ' is an engine control');
    assert.ok(side.includes('#tfbar #' + id + ',') || side.includes('#tfbar #' + id + '{'), id + ' hidden on the top bar');
  }
  assert.ok(side.includes('#tfbar #btn-demand2,#tfbar #btn-supply2'));
  assert.ok(side.includes('var OFF_TOP = [') && !/OFF_TOP[^;]*removeChild/.test(side), 'the hidden controls stay in the page');
});

test('Demand and Supply rows join the Indicators menu and press the same switches', () => {
  const side = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-desk-side.js'), 'utf8');
  assert.ok(side.includes('SUPPLY AND DEMAND'));
  assert.ok(side.includes('root.jhToggleDemand') && side.includes('root.jhToggleSupply'));
  assert.ok(side.includes('m.querySelector("[data-fib]")'), 'rows sit in the Indicators menu, before Draw Fibonacci');
});

test('search and chart icons share one line, the tabs sit on their own line under it with a show/hide switch, Data and File move to TOP', () => {
  assert.ok(SIDE.includes('bar.insertBefore(wrap, bar.firstChild)'), 'the symbol search block moves to the front of #tfbar');
  assert.ok(SIDE.includes('watch("tabbar")') && SIDE.includes('watch("tfbar")'), 'it is put back after every redraw of the bar');
  assert.ok(SIDE.includes('#app>#tfbar,#jh-ah-top>#tfbar{order:-2}#app>#tabbar,#jh-ah-top>#tabbar{order:-1}'), 'tabs line under the search line, pinned or full-page');
  assert.ok(SIDE.includes('t.id = "jh-tabs-tog"') && SIDE.includes('"jh-tabs-line"') && SIDE.includes('html.jh-notabs body #tabbar'));
  assert.ok(SIDE.includes('["chart-data-sources", "jh-imp-btn", "jh-ds-pro"]'), 'Data and File slots in the Pages group');
  assert.ok(SIDE.includes('place(file, "jh-imp-btn")'), 'the File button is moved, keeping its handler');
  assert.ok(AIDESK.includes('/jh-chart-desk-side.js?v=7'), 'the loader address is bumped');
});

// Khalid, 2026-12-14 00:04 UTC: "Put all the different hear maps under TOP tab".
test('every heat map sits in the first TOP group, the heat map pages included', () => {
  const g = SIDE.slice(SIDE.indexOf('var GROUPS = ['), SIDE.indexOf('var HEAT_PAGES'));
  const first = g.match(/\["Heat maps", \[([^\]]*)\]\]/);
  assert.ok(first && g.indexOf('["Heat maps"') < g.indexOf('["Stocks"'), 'Heat maps is the first group');
  for (const id of ['btn-heat', 'btn-rmap', 'btn-corm', 'btn-gmac', 'btn-gcyc', 'btn-data', 'hm-mmap', 'hm-ind', 'hm-xa', 'hm-sig', 'hm-cry']) {
    assert.ok(first[1].includes('"' + id + '"'), id);
    assert.equal(g.split('"' + id + '"').length, 2, id + ' is listed once');
  }
  for (const page of ['/market-map.html', '/heatmap.html', '/cross-asset.html', '/signal-orthogonality.html', '/crypto/index.html'])
    assert.ok(fs.existsSync(path.join(__dirname, '..', page.replace(/^\//, ''))), page);
});
test('the TOP panel charts the ready-made spreads and ratios through the engine', () => {
  assert.ok(SIDE.includes('section("Spreads and ratios", "spreads")') && SIDE.includes('root.jhFormulaPresets'));
  assert.ok(SIDE.includes('new CustomEvent("jh-chart-open", { detail: { symbol: p[0] } })'));
});

