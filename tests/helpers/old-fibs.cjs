'use strict';
// The fib tools as they were on the live chart until 2026-12-22: the same drawings and the same clicks, run on any version of
// jh-chart-drawpro.js, give a list of shapes that can be compared one to one.
const { page } = require('./draw-studio-page.cjs');
function num(v) { return v.replace(/-?\d+(\.\d+)?/g, (n) => String(Math.round(+n * 100) / 100)); }
function shapes(svg) {
  const out = [];
  String(svg).replace(/<(line|rect|circle|path|text) ([^>]*?)\/?>([^<]*)/g, (_, tag, at, body) => {
    const a = {}; at.replace(/([\w-]+)="([^"]*)"/g, (_m, k, v) => { a[k] = v; });
    ['style', 'vector-effect', 'stroke-linecap', 'stroke-linejoin'].forEach((k) => delete a[k]);
    if (a.fill === 'none' && tag !== 'rect') delete a.fill;
    if (a.stroke === 'none') { delete a.stroke; delete a['stroke-width']; }
    out.push(tag + ' ' + Object.keys(a).sort().map((k) => k + '=' + num(a[k])).join(' ') + (tag === 'text' ? ' | ' + body.replace(/\s+/g, ' ') : ''));
  });
  return out;
}
const PTS = [[10, 80], [40, 130], [55, 100]];
const NEED = { fib: 2, fibext: 3, fibch: 2, fibfan: 2, fibtz: 2, fibarc: 2 };
function run(code) {
  const out = {};
  Object.keys(NEED).forEach((kind) => {
    const p = page({ code }), pts = PTS.slice(0, NEED[kind]).map((q) => ({ time: p.bars[q[0]].time, price: q[1] }));
    const base = () => ({ id: 'x', kind, points: JSON.parse(JSON.stringify(pts)) });
    out[kind] = shapes(p.paint(base()));
    out[kind + ' selected'] = shapes(p.paint(base(), true));
    out[kind + ' one colour, 4 px'] = shapes(p.paint(Object.assign(base(), { color: '#2962ff', cpick: true, w: 4, wpick: true })));
    out[kind + ' down'] = shapes(p.paint(Object.assign(base(), { points: base().points.map((q, i) => ({ time: q.time, price: [130, 80, 110][i] })) })));
    p.S.dark = false; out[kind + ' light'] = shapes(p.paint(base()));
    // placed by hand: the first press near a bar's high (the magnet takes it), the others in the open; the preview on the way
    const q = page({ code }); q.S.tool = kind;
    q.down(203, 170); q.up(203, 170); q.move(388, 90, { buttons: 0 });
    out[kind + ' preview'] = shapes(q.win.jhDrawOverlay(1000, 500));
    q.down(388, 90); q.up(388, 90);
    if (NEED[kind] > 2) { q.move(551, 260, { buttons: 0 }); q.down(551, 260); q.up(551, 260); }
    out[kind + ' placed'] = JSON.parse(JSON.stringify(q.S.drawings.map((d) => ({ kind: d.kind, points: d.points, color: d.color || null, w: d.w || null }))));
    // moved by its body, then an end taken hold of without selecting first
    const m = page({ code, drawings: [base()] }); m.paintAll();
    const mid = m.at0(m.S.drawings[0], 0), to = m.at0(m.S.drawings[0], 1), x = (mid[0] + to[0]) / 2, y = (mid[1] + to[1]) / 2;
    if (kind !== 'fibfan' && kind !== 'fibtz') { m.drag(x, y, x + 60, y + 20); out[kind + ' moved'] = m.S.drawings[0].points.map((z) => [z.time, Math.round(z.price * 100) / 100]); }
    const h = page({ code, drawings: [base()] }); h.paintAll();
    h.move(to[0], to[1], { buttons: 0 }); out[kind + ' under the pointer'] = shapes(h.paint(h.S.drawings[0]));
    h.drag(to[0], to[1], to[0] + 50, to[1] + 41); out[kind + ' end moved'] = h.S.drawings[0].points.map((z) => [z.time, Math.round(z.price * 100) / 100]);
  });
  return out;
}
module.exports = { run, shapes, NEED };
