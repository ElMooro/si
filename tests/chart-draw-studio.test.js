// Dec 22 2026, Khalid 01:51 UTC: his charting site's drawing tools "are much better. Make my drawing tools on the chart just like
// them". jh-chart-drawpro.js 2.0: one-move placing, exact points, bodies that drag at once, one clean look, a settings window.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const R = path.resolve(__dirname, '..');
const DP = require('../jh-chart-drawpro.js');
const { page } = require('./helpers/draw-studio-page.cjs');

const ENG = fs.readFileSync(path.join(R, 'jh-chart-engine.js'), 'utf8');
function engineTools() {
  const g = ENG.slice(ENG.indexOf('var GROUPS = ['), ENG.indexOf('var INDS = ['));
  return [...g.matchAll(/\["([a-z0-9]+)","[^"]*","([^"]+)"\]/g)].map((m) => [m[1], '', m[2]]);
}

test('press, drag, release places a line at the exact points, in the one default look', () => {
  const p = page(); p.S.tool = 'trend';
  p.drag(203, 101, 457, 303);
  assert.equal(p.S.drawings.length, 1);
  const d = p.S.drawings[0];
  assert.equal(d.kind, 'trend'); assert.equal(d.v, 2); assert.equal(d.color, '#f7931a'); assert.equal(d.w, 2); assert.equal(d.style, 'solid');
  assert.deepEqual([p.at(d, 0), p.at(d, 1)], [[203, 101], [457, 303]], 'points stay between bars, nothing snaps');
  assert.equal(p.S.tool, 'cursor'); assert.equal(p.S.sel, d.id); assert.equal(p.S.undo, 1);
});
test('click, click works too, and Shift keeps a line flat', () => {
  const p = page(); p.S.tool = 'trend';
  p.click(100, 100); p.click(300, 120, { shiftKey: true });
  const d = p.S.drawings[0];
  assert.equal(p.at(d, 0)[1], p.at(d, 1)[1]);
});
test('an unselected drawing is grabbed by its body and moved in one move', () => {
  const p = page(); p.S.tool = 'trend'; p.drag(200, 100, 400, 300); const d = p.S.drawings[0];
  p.S.sel = null; p.paintAll();
  const saves = p.S.saves;
  p.drag(300, 200, 350, 170);
  assert.deepEqual([p.at(d, 0), p.at(d, 1)], [[250, 70], [450, 270]]);
  assert.equal(p.S.sel, d.id); assert.equal(p.S.saves, saves + 1, 'one save, so one undo step');
});
test('handles show and work only on the selected drawing', () => {
  const p = page(); p.S.tool = 'trend'; p.drag(200, 100, 400, 300); const d = p.S.drawings[0];
  assert.doesNotMatch(p.paint(d, false), /jhdp-h/);
  assert.equal((p.paint(d, true).match(/jhdp-h/g) || []).length, 2);
  p.paintAll(); p.drag(400, 300, 420, 250);
  assert.deepEqual([p.at(d, 0), p.at(d, 1)], [[200, 100], [420, 250]]);
});
test('one click lands a whole long or short position, reward twice the risk', () => {
  for (const [k, dir] of [['longpos', 1], ['shortpos', -1]]) {
    const p = page(); p.S.tool = k; p.click(300, 250);
    const d = p.S.drawings[0], e = d.points[0].price, t = d.points[1].price;
    assert.equal(p.at(d, 1)[0], 380);
    assert.ok((t - e) * dir > 0 && (e - d.stop) * dir > 0);
    assert.ok(Math.abs(DP.riskReward(e, t, d.stop) - 2) < 1e-6);
    const svg = p.paint(d, true);
    assert.match(svg, /Target [\d.]+ \([+-]/); assert.match(svg, /Stop [\d.]+/); assert.match(svg, /R:R 2\.00/);
    assert.equal((svg.match(/jhdp-h/g) || []).length, 3);
    // the stop moves on its own; the body carries all three levels
    const y = p.D.debug.geo[d.id].hp[2]; p.S.sel = d.id; p.drag(y.x, y.y, y.x, y.y + 8 * dir);
    assert.ok(Math.abs(DP.riskReward(e, t, d.stop) - 80 / 48) < 0.02);
    const s0 = d.stop; p.paintAll(); p.drag(340, 250 - 30 * dir, 340, 250 - 30 * dir + 40);
    assert.ok(Math.abs(d.stop - (s0 - 10)) < 1e-6 && Math.abs(d.points[0].price - (e - 10)) < 0.01);
  }
});
test('a rectangle has eight handles; a corner and a side change only what they should', () => {
  const p = page(); p.S.tool = 'rect'; p.drag(200, 100, 400, 300); const d = p.S.drawings[0];
  assert.equal((p.paint(d, true).match(/jhdp-h/g) || []).length, 8);
  p.drag(400, 200, 450, 260);                                   // right side
  assert.deepEqual([p.at(d, 0), p.at(d, 1)], [[200, 100], [450, 300]]);
  p.paintAll(); p.drag(200, 300, 180, 330);                     // bottom left corner
  assert.deepEqual([p.at(d, 0), p.at(d, 1)], [[180, 100], [450, 330]]);
});
test('a channel: the first side in one move, then its width', () => {
  const p = page(); p.S.tool = 'channel';
  p.drag(200, 300, 400, 200); assert.equal(p.S.drawings.length, 0);
  p.click(300, 330);
  const d = p.S.drawings[0]; assert.equal(d.points.length, 3);
  p.paint(d, true); const h = p.D.debug.geo[d.id].hp[2];
  assert.deepEqual([Math.round(h.x), Math.round(h.y)], [300, 330]);
});
test('brush is thinned, path ends on a second press of its last point or Enter', () => {
  const p = page(); p.S.tool = 'brush'; p.down(100, 100);
  for (let i = 1; i <= 60; i++) p.move(100 + i * 4, 100 + (i > 30 ? 60 - i : i) * 3);
  p.up(340, 100);
  const b = p.S.drawings[0]; assert.equal(b.kind, 'brush'); assert.ok(b.points.length < 12 && b.points.length >= 3, String(b.points.length));
  p.S.tool = 'path'; p.tick(); p.click(100, 100); p.click(200, 200); p.click(300, 100); p.click(300, 100);
  assert.equal(p.S.drawings[1].points.length, 3); assert.equal(p.S.tool, 'cursor');
  p.S.tool = 'polyline'; p.tick(); p.click(100, 100); p.click(200, 200); p.click(300, 100); p.key('Enter');
  assert.equal(p.S.drawings[2].points.length, 3);
  p.S.tool = 'polyline'; p.tick(); p.click(100, 100); p.click(200, 200); p.click(300, 100); p.click(101, 101);
  assert.equal(p.S.drawings[3].closed, true);
});
test('the earlier fibs are back: same shapes, same clicks, same handles as on the live chart before 2.0', () => {
  const was = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/chart-old-fibs/shapes.json'), 'utf8')), now = require('./helpers/old-fibs.cjs').run();
  assert.ok(Object.keys(was).length >= 58);
  for (const k of Object.keys(was)) assert.deepEqual(now[k], was[k], k);
});
test('fib: two clicks or one drag, nine levels in their own colours; the bar can still restyle it', () => {
  const p = page(); p.S.tool = 'fib'; p.drag(200, 300, 400, 100); const d = p.S.drawings[0];
  assert.equal(d.v, undefined); assert.equal(d.color, undefined);
  let svg = p.paint(d, false); for (const c of ['#f23645', '#f28c28', '#f6c25a', '#4cc5ab', '#33b5cf', '#6a4fd1']) assert.ok(svg.includes(c), c);
  p.D.debug.setPath(d, 'color', '#2962ff'); p.D.debug.setPath(d, 'w', 4); d.style = 'dash'; d.fillOp = 0.2;
  svg = p.paint(d, false); assert.doesNotMatch(svg, /stroke="#f23645"/); assert.match(svg, /stroke="#2962ff" stroke-width="4" stroke-dasharray="7 5"/); assert.match(svg, /,0\.2/);
  const s = DP.styleOf(d), n = DP.putStyle({ id: 'q', kind: 'fib', points: d.points }, s); assert.equal(n.v, undefined); assert.equal(n.color, '#2962ff'); assert.equal(n.w, 4);
});
test('fibs drawn with 2.0 come back in the earlier look; one with its own levels, and a sloped channel, stay as made', () => {
  const T = 1700006400, D = 86400, pt = (i, price) => ({ time: T + i * D, price }), f = (o) => Object.assign({ id: 'z', kind: 'fib', v: 2, color: '#f7931a', w: 2, style: 'solid', points: [pt(10, 80), pt(40, 130)] }, o);
  const p = page(), was = JSON.parse(fs.readFileSync(path.join(__dirname, 'fixtures/chart-old-fibs/shapes.json'), 'utf8')), shapes = require('./helpers/old-fibs.cjs').shapes;
  const a = f({}); assert.deepEqual(shapes(p.paint(a)), was.fib); assert.deepEqual(a, { id: 'z', kind: 'fib', points: a.points });
  const b = f({ color: '#22d3ee', w: 3 }); p.paint(b); assert.equal(b.cpick, true); assert.equal(b.wpick, true); assert.equal(b.color, '#22d3ee');
  const own = f({ fib: { rev: true, ext: 'right', fmt: 'pct', prices: false } }), s2 = p.paint(own); assert.equal(own.v, 2); assert.ok(s2.includes('>61.8%<')); assert.ok(s2.includes('x2="940.0"'));
  const ch = f({ kind: 'fibch', points: [pt(10, 80), pt(40, 130), pt(30, 90)] }); p.paint(ch); assert.equal(ch.v, 2);
  assert.equal(DP.fibPrices('fib', [{ price: 200 }, { price: 100 }], [0.618], true)[0].price.toFixed(1), '138.2');
  assert.equal(DP.fibPrices('fib', [{ price: 100 }, { price: 400 }], [0.5], false, true)[0].price.toFixed(0), '200');
});
test('drawings saved before 2.0 still load, keep their white and their fib colours, and can be moved', () => {
  const T = 1700006400, D = 86400, pt = (i, price) => ({ time: T + i * D, price });
  const old = [
    { id: 'a', kind: 'trend', points: [pt(10, 120), pt(30, 100)], color: '#2962ff', w: 1 },
    { id: 'b', kind: 'fib', points: [pt(10, 80), pt(40, 130)] },
    { id: 'c', kind: 'longpos', points: [pt(50, 100), pt(60, 120)], stop: 90 },
    { id: 'd', kind: 'rect', points: [pt(5, 140), pt(9, 130)], color: '#39ff14', cpick: true, w: 3, wpick: true },
    { id: 'e', kind: 'arc', points: [pt(5, 140), pt(9, 130)], color: '#2962ff' },
    { id: 'f', kind: 'hline', points: [pt(5, 60)], label: 'floor' },
    { id: 'g', kind: 'brush', points: [pt(5, 40), pt(6, 45), pt(8, 41)], color: '#2962ff' },
  ];
  const p = page({ drawings: old });
  const a = p.paint(old[0]); assert.match(a, /stroke="#ffffff"/); assert.doesNotMatch(a, /f7931a/);
  const b = p.paint(old[1]); assert.match(b, /#f23645/); assert.match(b, />2\.618 {2}\(/); assert.match(b, /x2="940\.0"/);
  assert.match(p.paint(old[3]), /stroke="#39ff14" stroke-width="3"/);
  assert.match(p.paint(old[4]), /A56\.6 56\.6 0 0 1 106\.6 40\.0" fill="none" stroke="#ffffff"/, 'an old arc keeps the half circle the engine gave it');
  assert.match(p.paint(old[5]), />floor</);
  assert.match(p.paint(old[2]), /R:R 2\.00/);
  p.paintAll(); p.drag(150, 140, 180, 140);
  assert.deepEqual(p.at(old[0], 0), [130, 120]); assert.equal(old[0].v, undefined);
});
// Khalid, 2026-12-22 04:43 UTC: "The support area and resistence area tools draw on the chart but dont stay on the chart".
// They were saved, but painted by the engine, which finds a point only when it sits exactly on a bar.
test('every tool stays on the chart: put down between two bars, moved, on another interval, after a reload', () => {
  const weekly = []; for (let i = 0; i < 40; i++) weekly.push({ time: 1700006400 + (i * 7 - 60) * 86400 + 43200, open: 100, high: 125, low: 80, close: 110, volume: 9 });
  const eng = Object.keys(DP.OWN).filter((k) => page().paint({ id: 'q', kind: k, v: 2, points: [{ time: 1700006400, price: 100 }, { time: 1700870400, price: 110 }] }) === null);
  assert.deepEqual(eng.sort(), ['frvp', 'regtrend'], 'only the two the engine puts on the nearest bar itself');
  assert.match(ENG, /if\(\(k==="frvp"\|\|k==="regtrend"\)|\(k==="frvp"\|\|k==="regtrend"\) && \(d\.points/); assert.match(ENG, /cpt=proSnapPts\(d\.points\)/);
  for (const k of Object.keys(DP.OWN)) {
    const p = page(); p.S.tool = k; p.tick();
    const n = DP.OWN[k], xy = [[203, 301], [264, 187], [327, 263], [381, 146], [446, 241], [503, 122], [568, 224]];
    if (k === 'brush' || k === 'highlight') p.drag(203, 301, 407, 203); else { for (let i = 0; i < Math.min(n, 7); i++) p.click(xy[i][0], xy[i][1]); if (n === 99) p.key('Enter'); }
    const d = p.S.drawings[0]; assert.ok(d, k); if (/^(text|note|callout)$/.test(k)) d.label = 'Hello';
    const seen = (q, w) => { const s = q.paint(w); if (eng.includes(k)) return assert.equal(s, null); assert.ok(s && /<(line|path|rect|polygon|text|circle|ellipse|polyline)/.test(s), k + ' is on the chart'); assert.doesNotMatch(s, /NaN|undefined/, k); };
    seen(p, d);
    if (k !== 'avwap') { d.points = d.points.map((z) => ({ time: z.time + 40000, price: z.price })); if (k === 'fib') assert.equal(d.v, undefined); seen(p, d); }
    const again = JSON.parse(JSON.stringify(d));
    seen(page({ drawings: [again] }), again);
    seen(page({ drawings: [again], bars: weekly }), again);
  }
});
test('areas: resistance red, support green, taken hold of by the body, restyled from the bar; a full storage says so', () => {
  const p = page(); p.S.tool = 'resz'; p.drag(203, 101, 303, 143); const d = p.S.drawings[0];
  let s = p.paint(d); assert.match(s, /#ff1744/); assert.match(s, /Resistance area/); assert.match(s, /width="7\d\d\.\d"/);
  p.paintAll(); p.drag(600, 120, 600, 160); assert.equal(p.at(d, 0)[1], 141);
  p.D.debug.setPath(d, 'color', '#2962ff'); p.D.debug.setPath(d, 'w', 4); s = p.paint(d); assert.equal(d.color, '#2962ff'); assert.match(s, /stroke-width="4"/); assert.doesNotMatch(s, /#ff1744/);
  const g = page(); g.S.tool = 'supz'; g.click(203, 301); g.click(303, 343); assert.match(g.paint(g.S.drawings[0]), /#39ff14/);
  assert.equal(p.S.toasts.length, 0); const f = page({ full: true }); f.S.tool = 'supz'; f.drag(203, 301, 303, 343); assert.match(f.S.toasts.join(), /storage is full/);
});
test('every tool paints with finite numbers, placed the way a hand would, and none is lost from the rail', () => {
  const all = Object.keys(DP.OWN);
  for (const k of all) {
    const p = page(); p.S.tool = k; p.tick();
    const n = DP.OWN[k], xy = [[200, 300], [260, 180], [320, 260], [380, 140], [440, 240], [500, 120], [560, 220]];
    if (k === 'brush' || k === 'highlight') p.drag(200, 300, 400, 200);
    else { for (let i = 0; i < Math.min(n, 5) || (n < 99 && i < n); i++) p.click(xy[i][0], xy[i][1]); if (n === 99) p.key('Enter'); }
    assert.equal(p.S.drawings.length, 1, k);
    const d = p.S.drawings[0]; if (/^(text|note|callout)$/.test(k)) d.label = 'Hello';
    for (const sel of [false, true]) { const s = p.paint(d, sel); if (s !== null) { assert.ok(s.length > 60, k); assert.doesNotMatch(s, /NaN|Infinity|undefined/, k); } }
    p.S.dark = false; const l = p.paint(d, false); if (l !== null) assert.doesNotMatch(l, /NaN|undefined/, k);
    assert.ok(p.D.debug.geo[d.id].hp.length || k === 'brush' || k === 'highlight', k + ' has handles');
  }
  const flat = engineTools(), g = DP.railGroups(flat), ids = g.flatMap((x) => x.tools.map((t) => t[0]));
  for (const t of flat) assert.ok(ids.includes(t[0]), t[0] + ' stays on the rail');
  for (const t of DP.NEW_TOOLS) assert.ok(ids.includes(t[1]), t[1]);
  assert.equal(new Set(ids).size, ids.length);
  assert.deepEqual(g.map((x) => x.id), ['cur', 'tr', 'fib', 'pt', 'pos', 'geo', 'arr', 'ann', 'ic', 'ms', 'zm']);
});
test('the magnet is off at first, weak near a bar, strong always; Ctrl turns it on for one point', () => {
  let p = page(); p.S.tool = 'hline'; p.click(303, 178); assert.equal(p.at(p.S.drawings[0], 0)[1], 178);
  p = page(); p.S.tool = 'hline'; p.click(303, 178, { ctrlKey: true });
  const near = [106, 108, 105, 107]; assert.ok(near.includes(Math.round(p.S.drawings[0].points[0].price)));
  p = page({ store: { 'jh-dp-magnet': '1' } }); p.S.tool = 'hline'; p.click(303, 400); assert.equal(p.at(p.S.drawings[0], 0)[1], 400, 'far from the bar: left alone');
});
test('visibility by interval, order, templates, sizing', () => {
  assert.deepEqual(DP.unitOf(86400), { u: 'day', n: 1 }); assert.deepEqual(DP.unitOf(604800), { u: 'week', n: 1 }); assert.deepEqual(DP.unitOf(14400), { u: 'hour', n: 4 });
  assert.equal(DP.visibleAt({ vis: { day: [false, 1, 366] } }, 86400), false); assert.equal(DP.visibleAt({ vis: { day: [false, 1, 366] } }, 604800), true);
  const p = page(); p.S.tool = 'trend'; p.drag(200, 100, 400, 300); p.S.drawings[0].vis = { day: [false, 1, 366] }; assert.equal(p.paint(p.S.drawings[0]), '');
  const a = ['x', 'y', 'z']; assert.equal(DP.reorder(a, 'x', 'front'), true); assert.deepEqual(a, ['y', 'z', 'x']); assert.equal(DP.reorder(a, 'x', 'up'), false);
  const s = DP.styleOf({ id: 1, kind: 'fib', color: '#fff', w: 3, points: [], fib: { ext: 'right' } }); assert.deepEqual(s, { color: '#fff', w: 3, fib: { ext: 'right' } });
  assert.deepEqual(DP.putStyle({ id: 2, kind: 'fib', style: 'dash', points: [1] }, s), { id: 2, kind: 'fib', points: [1], color: '#fff', w: 3, fib: { ext: 'right' }, v: 2 });
  assert.deepEqual(DP.posSize(10000, 1, 100, 95), { qty: 20, risk: 100 });
  assert.equal(DP.PALETTE.length, 70); assert.equal(new Set(DP.PALETTE).size, 70);
  assert.notEqual(DP.brighten('#f7931a'), '#f7931a');
});
test('copy and clone from the keys, delete stays with the engine; a phone gets a docked bar', () => {
  const p = page(); p.S.tool = 'trend'; p.drag(200, 100, 400, 300);
  p.key('d', { ctrlKey: true }); assert.equal(p.S.drawings.length, 2); assert.deepEqual(p.at(p.S.drawings[1], 0), [224, 124]);
  p.key('c', { ctrlKey: true }); p.key('v', { ctrlKey: true }); assert.equal(p.S.drawings.length, 3); assert.equal(new Set(p.S.drawings.map((d) => d.id)).size, 3);
  p.key('j', { altKey: true, code: 'KeyJ' }); assert.equal(p.S.tool, 'hray');
  p.key('Escape');
});

test('the publish step leaves the tools\' own colours alone', () => {
  // scripts/reskin_site.py repaints every colour in a file without this mark (the orange went live as #f28c28 on Dec 22)
  const src = require('fs').readFileSync(require('path').join(__dirname, '..', 'jh-chart-drawpro.js'), 'utf8');
  assert.ok(src.includes('jh-reskin-skip'));
});

test('the icons over the chart keep their clicks while a tool is in hand', () => {
  // the Windows app test of Dec 22: with a tool picked and nothing begun, every icon row on the chart was dead
  const src = require('fs').readFileSync(require('path').join(__dirname, '..', 'jh-chart-drawpro.js'), 'utf8');
  assert.match(src, /function onDown\(ev\) \{\s+if \(!C \|\| chartButton\(ev\)\) return;/);
  assert.match(src, /if \(chartButton\(ev\)\) return;\s+\/\/ the engine never sees a click/);
});
