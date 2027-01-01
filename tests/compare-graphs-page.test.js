// compare-graphs.html, jh-compare-graphs.js and jh-chart-tools.js: every part the script looks for stands on the page, every ready-made comparison
// has an address, and the chart's tool icons open real pages (Khalid, 2027-01-01: "Comparing two or 3 graphs is extremely important to me").
const test = require('node:test'), assert = require('node:assert'), fs = require('fs'), path = require('path');
const R = path.join(__dirname, '..'), read = (f) => fs.readFileSync(path.join(R, f), 'utf8'), C = require('../jh-compare-core.js');
const PAGE = read('compare-graphs.html'), JS = read('jh-compare-graphs.js'), TOOLS = read('jh-chart-tools.js'), GO = read('jh-chart-bbgo.js');
test('the page holds every part its script fills', () => {
  const made = new Set([...JS.matchAll(/id: '([\w-]+)'/g)].map((m) => m[1]));
  for (const id of new Set([...JS.matchAll(/\$\('([\w-]+)'\)/g)].map((m) => m[1]))) assert.ok(PAGE.includes('id="' + id + '"') || made.has(id), id);
  for (const f of ['jh-compare-core.js', 'jh-compare-graphs.js', 'jh-search-lib.js', 'jh-std-names.js', 'jh-nav-drawer.js']) assert.ok(PAGE.includes('/' + f), f);
});
test('every ready-made comparison can be linked, and every company number in them exists', () => {
  const block = JS.slice(JS.indexOf('var READY = ['), JS.indexOf('var SETS')), sets = [...JS.match(/var SETS = \{([^}]+)\}/)[1].matchAll(/'(r-[a-z]+)': (\d+)/g)].map((m) => [m[1], +m[2]]);
  assert.strictEqual(sets.length, (block.match(/\{ (l|r|up|k):/g) || []).length); assert.deepStrictEqual(sets.map((x) => x[1]), sets.map((_, i) => i));
  for (const [id] of sets) assert.ok(PAGE.includes('id="' + id + '"'), id);
  for (const m of block.matchAll(/R\('([A-Z.-]+):([a-z_]+):([qty])'\)/g)) assert.ok(C.metric(m[2]), m[0]);
  assert.ok(block.indexOf("'^GSPC'") > 0);
});
test('the chart loads its tool icons, compare first, and each opens a page of ours made for the panel', () => {
  assert.match(GO, /getElementById\("rrail"\)[^\n]*jh-chart-tools\.js/);
  const ids = [...TOOLS.matchAll(/\{ id: '([a-z]+)', n: '([^']+)'/g)]; assert.strictEqual(ids[0][1], 'compare'); assert.strictEqual(new Set(ids.map((x) => x[1])).size, ids.length);
  for (const m of TOOLS.matchAll(/'\/([a-z-]+\.html)\?panel=1/g)) assert.ok(fs.existsSync(path.join(R, m[1])), m[1]);
  assert.match(PAGE, /html\.cg-panel/); assert.match(read('jh-nav-drawer.js'), /compare: "jh-compare-graphs"/);
});
test('nothing private and no made-up figure stands in these files', () => {
  assert.doesNotMatch(PAGE + JS + TOOLS, /justhodl-ai-8|AKIA|api[_-]?key=|Math\.random|sampleData|mock/i);
});
