/* The COT desk's page (jh-cot-desk.js, cot-extremes.html) on a real document cut from ops 7020's dry run.
 * Run: node tests/cot-desk-page.test.js */
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const zlib = require('node:zlib');
const J = require('../jh-cot-desk.js');

const root = path.join(__dirname, '..');
const fx = name => JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, 'fixtures', name))).toString());
const doc = fx('cot-desk-document.json.gz');
const es = fx('cot-desk-market-13874A.json.gz');
const gold = fx('cot-desk-market-088691.json.gz');
const html = fs.readFileSync(path.join(root, 'cot-extremes.html'), 'utf8');
const script = fs.readFileSync(path.join(root, 'jh-cot-desk.js'), 'utf8');
const by = t => doc.markets.find(m => m.t === t);
const view = (over = {}) => Object.assign({ role: 'spec', win: '3y', scope: 'leaders', cls: null, color: 'rank', size: 'equal' }, over);
let n = 0;
const test = (name, fn) => { fn(); n++; console.log('ok   ' + name); };

test('the fixture is the engine\'s document and the page\'s own check of it finds nothing', () => {
  assert.equal(doc.schema, 'cot-desk.v1');
  assert.equal(doc.markets.filter(m => m.core).length, 62);
  const a = J.audit(doc);
  assert.ok(a.figures > 1000);
  assert.deepEqual(a.differ, []);
});

test('the check catches a net that is not longs less shorts, a wrong share, and a list of extremes the rows do not give', () => {
  const bad = JSON.parse(JSON.stringify(doc));
  bad.markets[0].g.nc.net += 1;
  assert.equal(J.audit(bad).differ.length, 1);
  assert.match(J.audit(bad).differ[0], /net .* is not .* less /);
  const bad2 = JSON.parse(JSON.stringify(doc));
  bad2.markets[0].g.nc.pct += 0.5;
  assert.equal(J.audit(bad2).differ.length, 1);
  const bad3 = JSON.parse(JSON.stringify(doc));
  bad3.summary.high = bad3.summary.high.concat(['ES']);
  assert.match(J.audit(bad3).differ[0], /high extremes/);
});

test('a role is answered by the group of the market\'s own report, or by none', () => {
  assert.equal(J.groupKey(doc, 'spec', by('ES')), 'nc');
  assert.equal(J.groupKey(doc, 'spec', by('GC')), 'nc');
  assert.equal(J.groupKey(doc, 'fast', by('ES')), 'lf');
  assert.equal(J.groupKey(doc, 'fast', by('GC')), 'mm');
  assert.equal(J.groupKey(doc, 'real', by('ES')), 'am');
  assert.equal(J.groupKey(doc, 'real', by('GC')), null);
  assert.equal(J.groupKey(doc, 'prod', by('ES')), null);
  assert.equal(J.groupKey(doc, 'prod', by('GC')), 'pm');
  assert.equal(J.groupKey(doc, 'deal', by('ES')), 'dl');
  assert.equal(J.groupKey(doc, 'deal', by('GC')), 'sw');
  assert.equal(J.reading(doc, 'real', by('GC')), null);
  assert.equal(J.reading(doc, 'comm', by('GC')).net, by('GC').g.cm.net);
});

test('the extremes are the engine\'s own for the opening view, in order, and move with the reader\'s choice', () => {
  const ex = J.extremes(doc, J.scopeRows(doc, view()), view());
  assert.deepEqual(ex.high.map(m => m.t).sort(), doc.summary.high.slice().sort());
  assert.deepEqual(ex.low.map(m => m.t).sort(), doc.summary.low.slice().sort());
  const rk = m => J.rankOf(J.reading(doc, 'spec', m), '3y');
  assert.deepEqual(ex.high.map(rk), ex.high.map(rk).sort((a, b) => b - a));
  assert.deepEqual(ex.low.map(rk), ex.low.map(rk).sort((a, b) => a - b));
  assert.ok(ex.ranked.length < 62 && !ex.ranked.includes(by('SOL')));          // Solana futures are under three years old: no rank, never a guess
  const fast = J.extremes(doc, J.scopeRows(doc, view({ role: 'fast' })), view({ role: 'fast' }));
  assert.notDeepEqual(fast.high.map(m => m.t), ex.high.map(m => m.t));
  const all = J.extremes(doc, J.scopeRows(doc, view({ scope: 'all' })), view({ scope: 'all' }));
  assert.ok(all.ranked.length > ex.ranked.length);
  const fx1 = J.scopeRows(doc, view({ cls: 'fx' }));
  assert.ok(fx1.length === 11 && fx1.every(m => m.cls === 'fx' && m.core));
});

test('a rank is said in words that fit the position: high and still short is least short, not long', () => {
  const s6 = by('6S').g.nc, mfs = by('MFS').g.nc, ng = by('NG').g.nc, si = by('SI').g.nc;
  assert.ok(s6.net < 0 && s6.p['3y'] >= 95 && mfs.net > 0 && ng.net < 0 && si.net > 0 && si.p['3y'] <= 5);
  assert.equal(J.phrase(s6, '3y'), 'least short in three years');
  assert.equal(J.phrase(mfs, '3y'), 'most long in three years');
  assert.equal(J.phrase(ng, '3y'), 'most short in three years');
  assert.equal(J.phrase(si, '3y'), 'least long in three years');
  assert.equal(J.phrase(by('ES').g.nc, '3y'), 'mid-range');
  assert.equal(J.phrase(by('SOL').g.nc, '3y'), '');
});

test('the rank through time on a market\'s sheet ends on the engine\'s own rank, window by window', () => {
  for (const [m, d, key] of [[by('ES'), es, 'nc'], [by('GC'), gold, 'nc']]) {
    const g = d.legacy.g[key], days = d.legacy.dates.map(J.dayNo);
    const ratio = g.l.map((l, i) => (l - g.s[i]) / d.legacy.oi[i]);
    for (const w of doc.windows) {
      const t = J.trail(days, ratio, w.weeks);
      assert.equal(t[t.length - 1], m.g[key].p[w.key], m.t + ' ' + w.key);
    }
  }
  const lf = es.detail.g.lf, days = es.detail.dates.map(J.dayNo), ratio = lf.l.map((l, i) => (l - lf.s[i]) / es.detail.oi[i]);
  assert.equal(J.trail(days, ratio, 156).pop(), by('ES').g.lf.p['3y']);
  const t = J.trail(days, ratio, 156);
  assert.ok(t.slice(0, 26).every(v => v === null));                  // too few earlier weeks: no rank
  const changed = ratio.slice(0, 500).concat(ratio.slice(500).map(v => v * 9));
  assert.deepEqual(J.trail(days, changed, 156).slice(0, 500), t.slice(0, 500));   // a week's rank never sees a later week
});

test('the class table counts every ranked market once', () => {
  const rows = J.scopeRows(doc, view()), b = J.breadth(doc, rows, view());
  assert.equal(b.reduce((s, c) => s + c.n, 0), rows.length);
  for (const c of b) assert.equal(c.bins.reduce((s, x) => s + x, 0), c.ranked);
  const meats = b.find(c => c.key === 'meats');
  assert.ok(meats.ranked === 4 && meats.median < 10);
  assert.equal(b.find(c => c.key === 'crypto').ranked, 4);           // six crypto leaders, two too young to rank over three years
});

test('a list sorts both ways with blanks last whichever way', () => {
  const rows = [{ v: 3 }, { v: null }, { v: 1 }, { v: undefined }, { v: 2 }, { v: NaN }];
  assert.deepEqual(J.sortBy(rows, r => r.v, 1).map(r => r.v).slice(0, 3), [1, 2, 3]);
  assert.deepEqual(J.sortBy(rows, r => r.v, -1).map(r => r.v).slice(0, 3), [3, 2, 1]);
  assert.ok(J.sortBy(rows, r => r.v, 1).slice(3).every(r => !(r.v > 0)) && J.sortBy(rows, r => r.v, -1).slice(3).every(r => !(r.v > 0)));
  assert.deepEqual(J.sortBy([{ v: 'b' }, { v: 'a' }, { v: 'c' }], r => r.v, 1).map(r => r.v), ['a', 'b', 'c']);
  const tie = [{ v: 1, k: 'x' }, { v: 1, k: 'y' }];
  assert.deepEqual(J.sortBy(tie, r => r.v, -1).map(r => r.k), ['x', 'y']);
});

test('the map gives every market one tile inside its class and inside the map', () => {
  for (const [scope, size] of [['leaders', 'equal'], ['leaders', 'oi'], ['all', 'equal']]) {
    const rows = J.scopeRows(doc, view({ scope })), w = 1100, h = J.mapHeight(w, rows.length);
    const lay = J.layout(doc, rows, { w, h, size });
    assert.equal(lay.n, rows.length);
    const seen = new Set();
    for (const c of lay.classes) for (const t of c.tiles) {
      assert.ok(!seen.has(t.m.id)); seen.add(t.m.id);
      assert.ok(t.m.cls === c.key && t.w > 0 && t.h > 0);
      assert.ok(t.x >= c.x - 0.01 && t.y >= c.y - 0.01 && t.x + t.w <= c.x + c.w + 0.01 && t.y + t.h <= c.y + c.h + 0.01);
      assert.ok(t.x >= 0 && t.x + t.w <= w + 0.01 && t.y + t.h <= h + 0.01);
    }
  }
  const eq = J.layout(doc, J.scopeRows(doc, view()), { w: 1100, h: 500, size: 'equal' }).classes.find(c => c.key === 'ust').tiles.map(t => t.w * t.h);
  assert.ok(Math.max(...eq) / Math.min(...eq) < 1.02);               // equal means equal
  assert.ok(J.mapHeight(390, 62) > J.mapHeight(1400, 62) && J.mapHeight(1400, 378) > J.mapHeight(1400, 62));
});

test('a tile\'s colour is its rank, or its move, and nothing when there is no figure', () => {
  assert.equal(J.divColor(0), J.COLORS.lowEnd);
  assert.equal(J.divColor(0.5), J.COLORS.mid);
  assert.equal(J.divColor(1), J.COLORS.highEnd);
  assert.equal(J.divColor(null), J.COLORS.none);
  assert.equal(J.divColor(7), J.COLORS.highEnd);
  assert.equal(J.inkOn(J.COLORS.lowEnd), '#0b0b0b');
  assert.equal(J.inkOn(J.COLORS.mid), '#ffffff');
  const ng = J.tileValue(doc, view(), by('NG'));
  assert.ok(ng.t < 0.05 && ng.text === String(Math.round(by('NG').g.nc.p['3y'])));
  const sol = J.tileValue(doc, view(), by('SOL'));
  assert.ok(sol.t === null && sol.text === '');
  const mv = J.tileValue(doc, view({ color: 'd1' }), by('NQ'));
  assert.ok(mv.t === 0 && mv.text.startsWith('−'));              // the week's largest selling: the full blue
  assert.equal(J.tileValue(doc, view({ role: 'real' }), by('GC')).r, null);
});

test('the page says when the next report is due and when it is late', () => {
  assert.deepEqual(J.nextDue(doc, '2026-11-28'), { next_report: '2026-11-24', due: '2026-11-27', late: true, age: 11 });
  assert.equal(J.nextDue(doc, '2026-11-27').late, false);
  assert.equal(J.nextDue(doc, '2026-11-20').age, 3);
  // the engine's own calendar, when the document carries it: Thanksgiving moves the next report to the Monday
  const held = Object.assign({}, doc, { next_report: { positions_of: '2026-11-24', due: '2026-11-30', moved_by: ['Thanksgiving Day'], current_for_days: 13 } });
  assert.deepEqual(J.nextDue(held, '2026-11-28'), { next_report: '2026-11-24', due: '2026-11-30', late: false, age: 11, known: true, moved_by: ['Thanksgiving Day'] });
  assert.equal(J.nextDue(held, '2026-12-01').late, true);
  assert.ok(/moves it from the Friday/.test(script) && /Until then this is the newest report there is/.test(script));
});

test('a stand-in price is named on the sheet and a window that holds a roll is marked, never dropped', () => {
  assert.ok(/m\.px\.stand/.test(script) && /no dollar figure is taken from it/.test(script));
  assert.ok(/not adjusted for the roll/.test(script) && /x\.e\.jump/.test(script) && /a\.jump/.test(script) && /cd-dag/.test(script));
  assert.ok(/\.cd-dag\{/.test(html) && /\.cd-stand\{/.test(html), 'the two marks are styled in the page frame');
});

test('figures are written the same way everywhere', () => {
  assert.equal(J.fmtInt(-93966, true), '−93,966');
  assert.equal(J.fmtInt(44668, true), '+44,668');
  assert.equal(J.fmtInt(null), '—');
  assert.equal(J.fmtPct(-4.48, 1, true), '−4.5%');
  assert.equal(J.fmtUsd(33975169639, true), '+$34.0bn');
  assert.equal(J.fmtUsd(-2605982000000), '−$2.61tn');
  assert.equal(J.fmtUsd(495631095), '$496m');
  assert.equal(J.fmtK(1122337), '1.12M');
  assert.equal(J.fmtDate('2026-11-17', true), 'Tue Nov 17, 2026');
  assert.equal(J.isoOf(J.dayNo('2024-02-29')), '2024-02-29');
  assert.deepEqual(J.niceTicks(-400000, 400000, 4), [-400000, -200000, 0, 200000, 400000]);
});

test('a name from the document is text, never markup, in a table file or a chart', () => {
  assert.equal(J.esc('<img src=x onerror=alert(1)>'), '&lt;img src=x onerror=alert(1)&gt;');
  const svg = J.barsSvg([{ label: '<b>x</b>', sub: '"q"', v: 1, text: '<i>', tip: '<script>' }], { w: 600 });
  assert.ok(!/<b>|<i>|<script>/.test(svg) && svg.includes('&lt;b&gt;x&lt;/b&gt;'));
  const csv = J.csvOf([{ label: 'A', get: r => r.a }, { label: 'B,"x"', get: r => r.b }], [{ a: 'he said "no"', b: 1 }, { a: null, b: 'x,y' }]);
  assert.equal(csv, 'A,"B,""x"""\n"he said ""no""",1\n,"x,y"');
});

test('bars keep their figures clear of the names; panels of lines share one time axis', () => {
  const svg = J.barsSvg([{ label: 'A', v: 5, text: 'five' }, { label: 'B', v: -3, text: 'minus three' }], { w: 600, labelW: 150, center: true });
  const zero = +/<line x1="([\d.]+)"/.exec(svg)[1];
  const xs = [...svg.matchAll(/<text x="([\d.]+)" y="[\d.]+" text-anchor="start"/g)].map(m => +m[1]);
  assert.ok(xs.length === 2 && xs.every(x => x > zero));             // both figures sit right of the zero line, never over a name
  const days = es.legacy.dates.slice(-60).map(J.dayNo);
  const built = J.timePanels(days, [{ title: 'Net', h: 100, zero: true, series: [{ name: 'a', color: '#fff', values: days.map((d, i) => i - 30) }, { name: 'b', color: '#000', values: days.map(() => null) }] },
                                    { title: 'Rank', h: 60, min: 0, max: 100, series: [{ name: 'r', color: '#fff', values: days.map((d, i) => i) }] }], { w: 800 });
  assert.equal((built.svg.match(/<path /g) || []).length, 2);         // a series with no figures draws no line
  assert.ok(built.geom.panels.length === 2 && built.geom.days === days && built.geom.panels[1].lo === 0 && built.geom.panels[1].hi === 100);
  assert.ok(built.svg.includes('class="cd-cross"') && built.svg.includes('class="cd-hit"'));
  assert.ok(J.spark([1, 2, null, 3], 96, 22).includes('<path') && J.spark([1], 96, 22) === '');
  assert.ok(J.rangeStrip(by('NG').g.nc, 1, 150).includes('<circle') && /no three-year range/.test(J.rangeStrip(by('SOL').g.nc, null, 150)));
});

test('the page is the desk; the first COT page is one click away and is not loaded until asked for', () => {
  assert.ok(html.includes('<div id="cot-desk"></div>') && html.includes('<script src="/jh-cot-desk.js"></script>'));
  assert.ok(html.includes('id="cot-view-btn"') && html.includes('>Previous view</button>') && html.includes('id="classic-view" hidden'));
  assert.ok(html.includes('<div id="content">') && html.includes('s.src="/cot-extremes.js"') && !html.includes('<script src="/cot-extremes.js">'));
  assert.ok(html.includes('view=classic') && html.includes('window.JHCotDesk.mount(desk)'));
  assert.ok(html.includes('id="cot-fallback" hidden') && html.includes('if(!api.doc()&&!desk.hidden)'));      // no desk document: the first page stands in, and says so
  assert.ok(html.includes('JHKit.mountHistContext("jhk-hist"'));     // the block that was under the first page is still under this one
  assert.equal(typeof require('../cot-extremes.js').rowOf, 'function');
});

test('every colour that measures something lives in the script the site\'s re-skin leaves alone', () => {
  assert.ok(script.includes('jh-reskin-skip'));
  for (const hex of [J.COLORS.lowEnd, J.COLORS.low, J.COLORS.high, J.COLORS.highEnd, J.COLORS.s1, J.COLORS.s2, J.COLORS.s3, J.COLORS.s4]) {
    assert.ok(!html.toLowerCase().includes(hex.toLowerCase()), hex + ' is in the page frame');
  }
  assert.deepEqual([J.GROUP_COLOR.nc, J.GROUP_COLOR.lf, J.GROUP_COLOR.mm], [J.COLORS.s1, J.COLORS.s1, J.COLORS.s1]);     // a group's colour follows the group
  for (const set of Object.values(J.SETS)) assert.equal(new Set(set.map(k => J.GROUP_COLOR[k])).size, set.length);       // no two groups on one chart share a colour
});

test('the page asks for the desk\'s documents and nothing else of its own', () => {
  assert.ok(script.includes('getJson("data/cot-desk.json")') && script.includes('doc.market_prefix || "data/cot-desk/"'));
  assert.ok(!/cftc\.gov|publicreporting/.test(script));
  assert.equal((script.match(/\.fetch\(/g) || []).length, 2);         // the document's address, and the same address at the site
});

test('a market\'s name is cut to the room its tile has, measured, and a name that fits is left whole', () => {
  assert.strictEqual(J.fitText('ES', 12, 60), 'ES');
  const cut = J.fitText('PJM WESTERN HUB REAL TIME PEAK', 9, 60);
  assert.ok(cut.length >= 3 && cut.length < 30 && 'PJM WESTERN HUB REAL TIME PEAK'.indexOf(cut) === 0, cut);
  assert.ok(J.textWidth(cut, 9) <= 60, 'the cut name fits');
  assert.ok(!/[\s.\-_/(]$/.test(cut), 'no dangling space or joiner at the cut');
  assert.ok(J.textWidth('ABCD', 10) > J.textWidth('AB', 10));
  assert.ok(/class="cd-map" data-jh-chrome="1"/.test(script), 'the map\'s own boxes are not numbered as sections');
  assert.ok(!/name\.slice\(0, Math\.max\(3, Math\.floor/.test(script), 'no name is cut by counting characters');
});

console.log(n + ' tests passed');
