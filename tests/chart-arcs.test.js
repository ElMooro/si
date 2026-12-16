'use strict';
// Khalid 2026-12-16 18:09 UTC: a half circle drawing tool to see a top breaking down, and "Resistance area" / "Support area"
// indicators that shade a whole zone instead of a single line. jh-chart-arcs.js does the work for both charts.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');

const ROOT = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(ROOT, f), 'utf8');

function load() {
  const win = {};
  vm.runInNewContext(read('jh-chart-arcs.js'), { window: win, Date, Math, JSON, String, Number, Array, isFinite });
  return win;
}

test('the arc goes through its three clicks', () => {
  const A = load().JHArcAreas;
  const L = { x: 100, y: 300 }, P = { x: 200, y: 100 }, R = { x: 320, y: 320 };
  assert.equal(A.arcY(L, P, R, 200), 100);
  assert.equal(A.arcY(L, P, R, 320), 320);
  assert.equal(A.arcY(L, P, R, 100), 300);
  const mid = A.arcY(L, P, R, 260);
  assert.ok(mid > 100 && mid < 320, mid);
});

test('a rounding top breaks down on the first close below its right side; a bottom breaks up', () => {
  const A = load().JHArcAreas;
  const L = { x: 100, y: 300 }, P = { x: 200, y: 100 }, R = { x: 300, y: 300 };
  const yAt = (x) => A.arcY(L, P, R, x);
  const above = [210, 230, 250].map((x) => ({ x, y: yAt(x) - 20 }));
  assert.equal(A.findBreak('rtop', L, P, R, above), null);
  const brk = above.concat([{ x: 270, y: yAt(270) + 15, t: 1 }, { x: 290, y: yAt(290) + 30, t: 2 }]);
  assert.equal(A.findBreak('rtop', L, P, R, brk).t, 1);
  // before the top nothing counts
  assert.equal(A.findBreak('rtop', L, P, R, [{ x: 150, y: 400 }]), null);
  // past the right foot the foot's level is the line
  assert.equal(A.findBreak('rtop', L, P, R, [{ x: 400, y: 310, t: 9 }]).t, 9);
  const L2 = { x: 100, y: 100 }, B = { x: 200, y: 300 }, R2 = { x: 300, y: 100 };
  assert.equal(A.findBreak('rbot', L2, B, R2, [{ x: 250, y: A.arcY(L2, B, R2, 250) + 10 }]), null);
  assert.ok(A.findBreak('rbot', L2, B, R2, [{ x: 250, y: A.arcY(L2, B, R2, 250) - 10, t: 5 }]));
});

test('the drawing marks the break with its date and close, or says it is holding', () => {
  const A = load().JHArcAreas;
  const P = [{ x: 100, y: 300 }, { x: 200, y: 100 }, { x: 300, y: 300 }];
  const day = 86400, t0 = Date.UTC(2026, 2, 2) / 1000;
  // screen: x = (t - t0) / day, y = 400 - price
  const xy = (t, p) => ({ x: (t - t0) / day, y: 400 - p });
  const holding = [{ time: t0 + 250 * day, close: 400 - (A.arcY(P[0], P[1], P[2], 250) - 30) }];
  let svg = A.paint('rtop', P, { w: 800, h: 400, bars: holding, xy });
  assert.match(svg, /<path d="M100\.0 300\.0 A100\.0 200\.0 0 0 1 200\.0 100\.0 A100\.0 200\.0 0 0 1 300\.0 300\.0/);
  assert.match(svg, /Rounding top · holding/);
  const broke = holding.concat([{ time: t0 + 270 * day, close: 400 - (A.arcY(P[0], P[1], P[2], 270) + 25) }]);
  svg = A.paint('rtop', P, { w: 800, h: 400, bars: broke, xy });
  assert.match(svg, /Broke down/);
  assert.match(svg, /broke down Nov 27 '26 at /);
  assert.match(svg, /stroke="#ff1744"/);
  // a bottom is drawn the other way round and in green
  const bsvg = A.paint('rbot', [{ x: 100, y: 100 }, { x: 200, y: 300 }, { x: 300, y: 100 }], { w: 800, h: 400, bars: [], xy });
  assert.match(bsvg, / 0 0 0 200\.0 300\.0/);
  assert.match(bsvg, /#39ff14/);
  assert.match(bsvg, /no close above it yet/);
});

test('hand-drawn areas shade a band to the right edge and say where price sits', () => {
  const A = load().JHArcAreas;
  const xy = (t, p) => ({ x: t, y: 400 - p });
  const P = [{ x: 50, y: 400 - 110, p: 110 }, { x: 60, y: 400 - 104, p: 104 }];
  let s = A.paint('resz', P, { w: 700, h: 400, bars: [{ time: 1, close: 100 }], xy });
  assert.match(s, /<rect x="50\.0" y="290\.0" width="650\.0" height="6\.0" fill="#ff1744" fill-opacity="\.15"/);
  assert.match(s, /Resistance area 104\.00 – 110\.00 · 4\.0% above price/);
  s = A.paint('resz', P, { w: 700, h: 400, bars: [{ time: 1, close: 107 }], xy });
  assert.match(s, /testing it/);
  s = A.paint('supz', P, { w: 700, h: 400, bars: [{ time: 1, close: 100 }], xy });
  assert.match(s, /Support area 104\.00 – 110\.00 · broken below/);
});

function bars() {
  // a range: highs touch ~110 four times, lows touch ~90 four times, last close 100
  const out = [], t0 = 1700000000;
  for (let i = 0; i < 200; i++) {
    const ph = (i % 40) / 40, c = 100 + 9 * Math.sin(ph * 2 * Math.PI);
    out.push({ time: t0 + i * 86400, open: c, high: c + 1 + (i % 40 === 10 ? 0.4 : 0), low: c - 1, close: c });
  }
  out[out.length - 1].close = 100;
  return out;
}

test('the indicators find zones from real swing prices: resistance above, support below', () => {
  const A = load().JHArcAreas;
  const z = A.zones(bars());
  assert.ok(z.res.length >= 1 && z.sup.length >= 1, JSON.stringify(z).slice(0, 300));
  assert.ok(z.res[0].lo > 100 && z.res[0].hi >= 109 && z.res[0].hi <= 111, JSON.stringify(z.res[0]));
  assert.ok(z.sup[0].hi < 100 && z.sup[0].lo >= 89 && z.sup[0].lo <= 91, JSON.stringify(z.sup[0]));
  assert.ok(z.res[0].touches >= 2 && z.sup[0].touches >= 2);
  assert.deepEqual(A.zones(bars().slice(0, 20)).res, []);
});

test('the indicator layer draws only the switched-on areas', () => {
  const W = load();
  const b = bars();
  assert.equal(W.jhSrAreas(b, [{ id: 'resarea', on: 0 }]), null);
  const pack = W.jhSrAreas(b, [{ id: 'resarea', on: 1 }]);
  assert.ok(pack.zones.length >= 1 && pack.zones.every((z) => /^Resistance area/.test(z.lab)));
  const svg = W.jhSrAreasSvg(b, [{ id: 'resarea', on: 1 }, { id: 'suparea', on: 1 }], { w: 900, h: 500, xy: (t, p) => ({ x: (t - b[0].time) / 86400 * 4, y: 500 - (p - 80) * 12 }) });
  assert.match(svg, /Resistance area/);
  assert.match(svg, /Support area/);
  assert.match(svg, /touches/);
  assert.ok(W.JHArcAreas.last && W.JHArcAreas.last.res.length >= 1);
});

test('main chart: Shapes tools, 3 clicks for the arcs, indicators in LEVELS, drawn through the module', () => {
  const e = read('jh-chart-engine.js');
  assert.match(e, /\["rtop","◠","Rounding top"\],\["rbot","◡","Rounding bottom"\],\["resz","▤","Resistance area"\],\["supz","▥","Support area"\]/);
  assert.match(e, /triangle\|rtop\|rbot\)\$\/\.test\(k\)\) return 3;/);
  assert.match(e, /\{id:"resarea",n:"Resistance area",c:"#ff1744",on:0,k:"area",cat:"Levels"\}/);
  assert.match(e, /\{id:"suparea",n:"Support area",c:"#39ff14",on:0,k:"area",cat:"Levels"\}/);
  assert.match(e, /row\("resarea","Resistance area"\)\+\n\s*row\("suparea","Support area"\)\+/);
  assert.match(e, /window\.jhArcDraw\(k, pts, d, \{w:w,h:h,xy:xy,bars:lastBars\}\)/);
  assert.match(e, /if\(areaOn\) parts\.push\(window\.jhSrAreasSvg\(lastBars, INDS, \{w:w,h:h,xy:xy\}\)\);/);
  assert.match(e, /!proOn && !areaOn\)/);
  const q = read('jh-chart-quickbar.js');
  ['rtop', 'rbot', 'resz', 'supz'].forEach((k) => assert.ok(q.includes('["' + k + '", '), k));
});

test('second chart: same four tools in Shapes, painted by the module, which the kit loads on both charts', () => {
  const k = read('jh-draw-kit.js');
  assert.match(k, /rtop: \["Rounding top", "rtop", 3\], rbot: \["Rounding bottom", "rbot", 3\], resz: \["Resistance area", "resz", 2\], supz: \["Support area", "supz", 2\]/);
  assert.match(k, /\["geo", "Shapes", \["rect", "ell", "circ", "tri", "path", "rtop", "rbot", "resz", "supz"\]\]/);
  assert.match(k, /case "rtop": case "rbot": case "resz": case "supz":[\s\S]{0,200}?root\.JHArcAreas\.paint\(d\.k, P,/);
  assert.match(k, /arcs\.src = "\/jh-chart-arcs\.js\?v=/);
  assert.match(read('jh-chart-arcs.js'), /^\/\* jh-reskin-skip \*\//);
});

test('main chart: the default blue a new drawing gets keeps the arc red, a picked colour wins', () => {
  const W = load();
  const d = { color: '#2962ff', points: [{ time: 0, price: 100 }, { time: 100, price: 300 }, { time: 200, price: 100 }] };
  const xy = (t, p) => ({ x: t, y: 400 - p });
  assert.match(W.jhArcDraw('rtop', [], d, { w: 500, h: 400, xy, bars: [] }), /stroke="#ff1744"/);
  d.color = '#ab47bc';
  assert.match(W.jhArcDraw('rtop', [], d, { w: 500, h: 400, xy, bars: [] }), /stroke="#ab47bc"/);
});

test('the byte ledger takes the arc and area edits off first, back to the engine as the top band left it', () => {
  const crypto = require('node:crypto');
  const ledger = require('./helpers/chart-macro-line-preservation.cjs');
  const L = JSON.parse(read('tests/fixtures/chart-arcs/pairs.json'));
  const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
  const eng = read('jh-chart-engine.js');
  assert.equal(sha(eng), L['jh-chart-engine.js'].after);
  assert.equal(sha(ledger.peelChartArcs(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].before);
});
