'use strict';
// Khalid, 2026-12-14: "Remove that line tahat says 2026-06-15 etc also when i add any indicator it should pull under volume so i can
// close it if i want like now i open fib but u cant figure out how to close it."
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const read = (f) => fs.readFileSync(path.join(__dirname, '..', f), 'utf8');
const LP = read('jh-chart-legend-plus.js'), AIDESK = read('jh-chart-ai-desk.js'), ENGINE = read('jh-chart-engine.js');

test('the crosshair readout line across the plot is hidden', () => {
  assert.ok(LP.includes('html body #hud{display:none!important}'));
  assert.ok(ENGINE.includes('hud.innerHTML=new Date((time+tzOff*3600)*1000)'), 'the line it hides is the engine\'s #hud');
});
test('Volume comes right under the symbol and every indicator and drawing follows with hide and close', () => {
  assert.ok(LP.includes('host.querySelector(".leg-row[data-kind=vol]")') && LP.includes('after.parentNode.insertBefore(vol, after.nextSibling)'));
  assert.ok(LP.includes('row("pane"') && LP.includes('row("draw"'));
  assert.ok(LP.includes('host.querySelectorAll(".leg-row[data-kind=pane],.leg-row[data-kind=draw]")'), 'old pane and drawing rows come off before a repaint adds them again');
  assert.ok(LP.includes('data-act=eye') && LP.includes('data-act=x'));
  assert.ok(LP.includes('root.jhDrawApi.toggle(id)') && LP.includes('root.jhDrawApi.remove(id)'));
});
test('the engine hands the legend its drawings and a way to redraw', () => {
  assert.ok(ENGINE.includes('window.jhDrawApi={') && ENGINE.includes('window.jhRenderLegend=function(){'));
  assert.ok(/remove:function\(id\)\{ if\(lockDraw\)/.test(ENGINE), 'locked drawings stay');
});
test('a small loader brings it in, and the two legend wrappers do not wrap each other forever', () => {
  assert.ok(AIDESK.includes('s.src = "/jh-chart-legend-plus.js?v=2";'));
  assert.ok(LP.includes('if (cur.__symx) w.__symx = cur.__symx;') && LP.includes('if (!cur || cur.__plus) return;'));
});
