// Dec 17 (main chat follow-up on Khalid's 18:02-18:04 UTC drawing tools asks): undo and redo cover moves, drags and style edits,
// like TradingView, not only adding and deleting drawings.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const R = path.resolve(__dirname, '..');
const read = f => fs.readFileSync(path.join(R, f), 'utf8');
const sha = s => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const ENG = read('jh-chart-engine.js');

// the engine's own drawing store, undo and redo, run on their own
function harness() {
  const a = ENG.indexOf('  /* 2026-12-17 undo / redo also cover moves');
  const b = ENG.indexOf('  function xy(t,p){');
  const c = ENG.indexOf('  function undoDraw(){');
  const d = ENG.indexOf('  function clearDraw(){');
  assert.ok(a > 0 && b > a && c > b && d > c);
  const src = 'var drawings=[], undo=[], redo=[], pending=null, selDraw=null, active="SPY", store={}, DRAW_KEY="k";' +
    'function loadJSON(k,f){ return store[k]?JSON.parse(store[k]):f; } function saveJSON(k,v){ store[k]=JSON.stringify(v); }' +
    'function drawSVG(){} function renderProps(){}' + ENG.slice(a, b) + ENG.slice(c, d) +
    'return { get d(){return drawings;}, set d(v){drawings=v;}, get u(){return undo;}, get r(){return redo;}, get p(){return pending;}, set p(v){pending=v;},' +
    ' save:saveDraw, load:loadDraw, undo:undoDraw, redo:redoDraw };';
  return new Function(src)();
}
const add = (H, item) => { H.d.push(item); H.u.push({ op: 'add', id: item.id, item }); H.save(); };

test('a drag is one undo step, redo puts it back', () => {
  const H = harness(); H.load();
  const t = { id: 'a', kind: 'trend', points: [{ time: 1, price: 10 }, { time: 2, price: 11 }], color: '#ffffff', w: 2 };
  add(H, t);
  t.points = t.points.map(p => ({ time: p.time + 5, price: p.price + 1 })); H.save();   // body drag ends
  assert.equal(H.u.length, 2); assert.equal(H.u[1].op, 'edit');
  H.undo();
  assert.deepEqual(H.d[0].points, [{ time: 1, price: 10 }, { time: 2, price: 11 }]);
  assert.equal(H.d[0], t, 'same object, so the bar and selection keep working');
  H.redo();
  assert.deepEqual(H.d[0].points, [{ time: 6, price: 11 }, { time: 7, price: 12 }]);
  H.undo(); H.undo();
  assert.equal(H.d.length, 0, 'second undo removes the drawing');
  H.redo(); H.redo();
  assert.equal(H.d.length, 1); assert.equal(H.d[0].points[0].time, 6);
});

test('colour, width, style and lock changes undo one at a time', () => {
  const H = harness(); H.load();
  const f = { id: 'f', kind: 'fib', points: [{ time: 1, price: 1 }, { time: 2, price: 2 }], color: '#ffffff', w: 2 };
  add(H, f);
  f.color = '#f23645'; H.save();
  f.w = 3; H.save();
  f.style = 'dash'; H.save();
  f.lock = true; H.save();
  assert.equal(H.u.filter(x => x.op === 'edit').length, 4);
  H.undo(); assert.equal(f.lock, undefined);
  H.undo(); assert.equal(f.style, undefined);
  H.undo(); assert.equal(f.w, 2);
  H.undo(); assert.equal(f.color, '#ffffff');
  H.redo(); H.redo(); assert.equal(f.color, '#f23645'); assert.equal(f.w, 3);
  f.color = '#4cc5ab'; H.save();
  assert.equal(H.r.length, 0, 'a new edit clears redo');
});

test('placing a drawing point by point is one undo step, and alert bookkeeping is not an edit', () => {
  const H = harness(); H.load();
  const p = { id: 'p', kind: 'channel', points: [{ time: 1, price: 1 }] };
  H.d.push(p); H.p = p; H.u.push({ op: 'add', id: 'p', item: p }); H.save();
  p.points.push({ time: 2, price: 2 }); H.save();
  p.points.push({ time: 3, price: 3 }); H.p = null; H.save();   // finished
  assert.equal(H.u.length, 1);
  p.points[0].price = 5; H.save();                              // a later drag is its own step
  assert.equal(H.u.length, 2);
  p.xside = 1; p.xfired = 123; H.save();
  assert.equal(H.u.length, 2, 'crossing-alert side and time are not undo steps');
  H.undo();
  assert.equal(p.points[0].price, 1); assert.equal(p.xside, 1, 'alert side kept');
  H.undo();
  assert.equal(H.d.length, 0);
});

test('the bar has undo and redo, and the engine hands them over', () => {
  assert.match(ENG, /undo:function\(\)\{ undoDraw\(\); \}, redo:function\(\)\{ redoDraw\(\); \}, history:function\(\)/);
  const dp = read('jh-chart-drawpro.js');
  assert.match(dp, /data-a="undo" title="Undo \(Ctrl\+Z\)"/);
  assert.match(dp, /data-a="redo" title="Redo \(Ctrl\+Y\)"/);
  assert.match(dp, /if \(a === "undo" \|\| a === "redo"\)/);
  assert.match(read('chart.html'), /<script src="\/jh-chart-drawpro\.js\?v=20261217b"><\/script>/);
  assert.match(read('chart.html'), /&tq=20261217&dund=20261217&(rgy=20261217&)?(?:six=20261218&)?fit=/);
});

test('the ledger takes this layer off first', () => {
  const L = require('./fixtures/chart-draw-undo/pairs.json');
  for (const f of ['chart.html', 'jh-chart-engine.js']) {
    assert.equal(sha(ledger.peelRangeYears(read(f), f)), L[f].after, f);   // Dec 17 range years layer sits on top (tests/chart-range-years.test.js)
    assert.equal(sha(ledger.peelDrawUndo(read(f), f)), L[f].before, f);
  }
});
