// Khalid, 2026-12-21 22:02 UTC, "Build all three", the third: proven tools first, the ones that showed no edge in a reference group.
// Moved, never removed. jh-tool-verdicts.js (menus), jh-proven-tools.js (page) over a real build of justhodl-tool-verdicts
// (tests/fixtures/tool-verdicts/doc.json, built from the live records of Dec 21 2026).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const root = path.join(__dirname, '..');
const read = (p) => fs.readFileSync(path.join(root, p), 'utf8');
const doc = require('./fixtures/tool-verdicts/doc.json');
const fresh = () => { delete require.cache[require.resolve('../jh-tool-verdicts.js')]; return require('../jh-tool-verdicts.js'); };
const T = require('../jh-tool-cats.js');
const P = require('../jh-proven-tools.js');

test('the site and the Windows app carry the same verdict file, and the app loads it before the tools categories', () => {
  assert.strictEqual(read('jh-tool-verdicts.js'), read('desktop/src/shared/toolverdicts.js'));
  assert.match(read('desktop/src/renderer/shell.html'), /toolverdicts\.js"><\/script>\s*<script src="\.\.\/shared\/toolcats\.js">/);
  assert.match(read('desktop/src/main/main.js'), /fetchDoc\('data\/tool-verdicts\.json'\)/);
  assert.match(read('desktop/src/preload/shell.js'), /onToolVerdicts: listen\('toolverdicts'\)/);
});

test('without the verdicts every menu keeps its plain list', () => {
  const V = fresh();
  assert.strictEqual(V.groupLinks(T.cats[1].links), null);
  assert.strictEqual(V.groupCat(T.cats[0]), null);
  assert.strictEqual(V.groupIcons(['xmom']), null);
  assert.strictEqual(V.set({ nonsense: 1 }), false);
});

test('grouping a category moves its pages and loses none; own order kept inside each group', () => {
  const V = fresh(); assert.ok(V.set(doc));
  for (const c of T.cats) {
    const g = V.groupCat(c);
    if (['t-launch', 't-compare', 't-hot', 't-maps', 't-screen', 't-journal', 't-shar', 't-auct', 't-fedbuy', 't-qe', 't-repo', 't-money', 't-famous', 't-cycle', 't-ways', 't-signs', 't-orders', 't-lead', 't-boom', 't-fallen', 't-khalid', 't-hide', 't-season', 't-crypto', 't-x', 't-onoff', 't-model', 't-assist', 't-code', 't-yt'].includes(c.id) && !g) continue;   // 2026-12-24: the data pages hold no tool in this fixture, so they keep their plain list
    assert.ok(g, c.id);
    const got = g.flatMap((k) => k.items.map((i) => i.href));
    for (const [href] of c.links) assert.ok(got.includes(href), c.id + ' keeps ' + href);
    if (c.id !== 't-proven') assert.strictEqual(got.length, c.links.length, c.id + ' has nothing twice');
    const rank = { proven: 0, risk: 1, pages: 2, ref: 3 };
    if (c.id !== 't-proven') assert.deepStrictEqual(g.map((k) => rank[k.key]), g.map((k) => rank[k.key]).slice().sort());
    for (const k of g) { const idx = k.items.map((i) => c.links.findIndex((l) => l[0] === i.href)); if (c.id !== 't-proven') assert.deepStrictEqual(idx, idx.slice().sort((a, b) => a - b)); }
  }
  const risk = V.groupCat(T.byId('t-risk'));
  assert.ok(risk.find((k) => k.key === 'pages').items.some((i) => i.href === '/risk-engine.html' && i.x.v === 'untested'), 'an untested page is not put with the failures');
});

test("every Quant and Turns icon on the chart has a verdict, and the groups follow it", () => {
  const V = fresh(); V.set(doc);
  const ui = read('jh-fred-ui.js');
  const q = [...ui.slice(ui.indexOf('var QUANT_QUICK')).matchAll(/\n    \["ind", "(\w+)"/g)].map((m) => m[1]);
  assert.ok(q.length >= 27, q.length);
  const turns = ['yac', 'cop', 'c3y', 'yzs', 'yoyf'];
  for (const id of q.concat(turns)) assert.ok(V.icon(id), id + ' has a verdict');
  const g = V.groupIcons(q);
  assert.strictEqual(g.proven.length + g.risk.length + g.ref.length, q.length);
  assert.ok(g.proven.includes('xgarch') && g.risk.includes('xmom') && g.ref.includes('xhurst'));
  // the title each icon already shows says the same verdict
  for (const id of q) {
    const t = ui.slice(ui.indexOf('["ind", "' + id + '"')).split('],\n')[0], m = /Verdict: ([^"]*)/.exec(t); if (!m) continue;
    const v = V.icon(id).v, say = m[1];
    if (/^a tested edge/.test(say)) assert.strictEqual(v, 'edge', id + ': ' + say);
    if (/^no tested edge/.test(say)) assert.ok(v === 'none' || v === 'weak', id + ': ' + say);
    if (/^cuts risk/.test(say)) assert.strictEqual(v, 'risk', id + ': ' + say);
  }
  assert.match(ui, /verdictGroups\(tl, "t"\)/); assert.match(ui, /verdictGroups\(ql, "q"\)/);
  assert.match(ui, /\.jhfu-rfc>\.jhfu-rf:not\(\.on\)\{display:none!important\}/);   // a lit reference icon stays in view
});

test('a verdict that changes moves the tool by itself', () => {
  const V = fresh(); V.set(doc); let n = 0; V.on(() => n++); assert.strictEqual(n, 1);
  const d2 = JSON.parse(JSON.stringify(doc)); d2.icons.xhurst = { v: 'edge', g: 'proven', id: 'hurst' };
  V.set(d2); assert.strictEqual(n, 2); assert.ok(V.groupIcons(['xhurst', 'xmom']).proven.includes('xhurst'));
  V.set(d2); assert.strictEqual(n, 2, 'the same document paints nothing again');
});

test('every tool on the list opens a real page and section; GO has the page and its board gets the groups', () => {
  for (const t of doc.tools) for (const h of [t.href].concat(t.links)) {
    const [f, hash] = h.replace(/^\//, '').split('#'); assert.ok(fs.existsSync(path.join(root, f)), t.id + ' ' + h);
    if (hash) assert.match(read(f), new RegExp('id="' + hash + '"'), t.id + ' ' + h);
  }
  assert.match(read('jh-chart-bbgo.js'), /id: "PROVEN", [^}]*href: "\/proven-tools\.html"/);
  const go = read('bb-go.html');
  assert.match(go, /<script src="\/jh-tool-verdicts\.js\?v=[^"]+"><\/script>\s*<script src="\/jh-chart-bbgo\.js/);
  assert.match(go, /window\.JHToolVerdicts\.on\(byVerdict\)/);
});

test('the page: counts add up, the S&P 500 held is the first row of every list, each tool shows once', () => {
  const c = doc.counts; assert.strictEqual(c.edge + c.risk + c.weak + c.none + c.untested, doc.tools.filter((t) => t.kind === 'tool').length);
  for (const vs of [['edge'], ['risk'], ['weak', 'none']]) {
    const h = P.table(doc, P.by(doc, vs), { family: true });
    assert.match(h, /<tbody><tr class='bench' data-t='SPY'>/); assert.strictEqual((h.match(/data-id=/g) || []).length, P.by(doc, vs).length);
  }
  const u = P.table(doc, P.by(doc, ['untested']), { plain: true }); assert.match(u, /NOT TESTED/); assert.doesNotMatch(u, /NO EDGE/);
  const ids = doc.tools.map((t) => t.id); assert.strictEqual(new Set(ids).size, ids.length);
  assert.ok(P.mapPoints(doc, 'late').length >= 25 && P.mapPoints(doc, 'early').length >= 25);
  assert.doesNotMatch(P.mapSvg(doc, 'late', 1200) + P.mapSvg(doc, 'late', 340), /NaN|undefined/);
  assert.match(P.changesHtml({ changes: [] }), /No tool has changed/);
});

// 2026-12-23 strict test (Khalid, Dec 23 03:36 UTC: "...exactly how would hedge funds and institutional investors want it"):
// every verdict carries what is left after trading costs, survivors and the luck bar (doc-strict.json: a build of Dec 23 2026)
test('strict test: a chip beside each verdict that trades, strongest first, the field explained, no luck claims', () => {
  const s = require('./fixtures/tool-verdicts/doc-strict.json');
  assert.ok(s.strict && /would look proven by luck alone/.test(s.strict.headline));
  const c = s.strict.counts, n = Object.keys(c).reduce((a, k) => a + c[k], 0);
  assert.strictEqual(n, s.tools.filter((t) => t.strict && t.kind === 'tool').length);
  const h = P.strictTable(s), rows = h.match(/data-st='([a-z_]+)'/g).map((x) => x.slice(9, -1));
  const ord = ['pass', 'after_costs', 'still_risk', 'weak', 'fails', 'risk_gone'];
  for (let i = 1; i < rows.length; i++) assert.ok(ord.indexOf(rows[i - 1]) <= ord.indexOf(rows[i]), rows.join());
  assert.strictEqual(rows[0], 'pass'); assert.match(h, /<tr class='bench'>/); assert.doesNotMatch(h, /NaN|undefined/);
  const t = P.table(s, P.by(s, ['edge']), { family: true });
  assert.match(t, /pt-st pass/); assert.doesNotMatch(t, /pt-st no_trades/);
  assert.match(P.strictTiles(s), /data-st='pass'[^]*data-st='risk_gone'/);
  assert.match(read('proven-tools.html'), /id="s-strict"[^]*id="pt-strict"[^]*id="s-map"/);
});

test('the proven tools held together: the index 60/40 first, then the mixes by return per swing, and a line each', () => {
  const ser = (n, g) => Array.from({ length: n }, (_, i) => ['20' + String(10 + Math.floor(i / 12)).padStart(2, '0') + '-' + String(i % 12 + 1).padStart(2, '0'), Math.pow(1 + g, i)]);
  const mk = (id, name, ratio) => ({ id, name, what: name, periods: { late: { ann: 0.08, vol: 0.09, worst: -0.17, ratio }, early: { ann: 0.07, worst: -0.3 } }, years: { '2024': 0.1, '2025': 0.05 }, curve: ser(60, 0.006), strict: id === 'index' ? undefined : { verdict: 'weak', label: 'Weak after costs' } });
  const mx = { best_late: 'three', mixes: [mk('index', 'Index 60/40', 0.83), mk('proven6040', 'Proven 60/40', 0.96), mk('three', 'Proven three', 1.07), mk('balanced', 'Risk balanced', 1.1)] };
  const html = P.mixTable(mx);
  const ids = [...html.matchAll(/data-mix='([a-z0-9]+)'/g)].map((m) => m[1]);
  assert.deepStrictEqual(ids, ['index', 'balanced', 'three', 'proven6040']);
  assert.strictEqual((P.mixCurve(mx, 900).match(/class='mixline'/g) || []).length, 4);
  assert.match(P.mixYears(mx), /2025/);
  assert.match(read('proven-tools.html'), /id="s-mix"[\s\S]*id="pt-mix"/);
  assert.match(read('jh-chart-bbgo.js'), /id: "PMIX".*\/proven-tools\.html#s-mix/);
});
