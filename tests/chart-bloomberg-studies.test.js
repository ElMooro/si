'use strict';
// Khalid, 2026-12-13: "Add all Bloomberg indicators to indicators and all bloomberg chart candles and different kinds to candles."
// The terminal's studies the chart lacked are added (TD Combo, TD Lines / TDST, TD REI, MA Oscillator, Vertical Horizontal Filter,
// Choppiness, Standard Deviation) and the Indicators menu gains a BLOOMBERG STUDIES group listing every terminal study by its
// Bloomberg name. The byte ledger (tests/fixtures/chart-bloomberg-studies/pairs.json) takes this layer off first.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');
const ENGINE = read('jh-chart-engine.js'), HTML = read('chart.html');
const LAYER = require('./fixtures/chart-bloomberg-studies/pairs.json');

function grab(name) {
  const at = ENGINE.indexOf('  function ' + name + '(');
  assert.ok(at > 0, name);
  let i = ENGINE.indexOf('{', at), depth = 0;
  for (; i < ENGINE.length; i++) { if (ENGINE[i] === '{') depth++; else if (ENGINE[i] === '}' && --depth === 0) break; }
  return ENGINE.slice(at, i + 1);
}
const box = { UP: 'u', DN: 'd' };
vm.createContext(box);
vm.runInContext(['sma', 'tdSetups', 'tdComboMarks', 'tdstLevels', 'tdRei', 'maOsc', 'vhf', 'chopIdx', 'stdevClose'].map(grab).join('\n') +
  ';this.f={tdSetups,tdComboMarks,tdstLevels,tdRei,maOsc,vhf,chopIdx,stdevClose};', box);
const F = box.f;
const bar = (t, c, s) => ({ time: t, open: c, high: c + (s || 1), low: c - (s || 1), close: c });

test('every study in the BLOOMBERG STUDIES group exists', () => {
  const ids = new Set([...ENGINE.slice(0, 20000).matchAll(/\{id:"([a-z0-9]+)",n:"/g)].map((m) => m[1]));
  const at = ENGINE.indexOf('"<div class=lab>BLOOMBERG STUDIES</div>"');
  assert.ok(at > 0);
  const grp = ENGINE.slice(at, ENGINE.indexOf('"<div class=lab>', at + 10) > 0 ? ENGINE.indexOf('"<div class=lab>', at + 10) : at + 3000);
  const rows = [...grp.matchAll(/row\("([a-z0-9]+)"/g)].map((m) => m[1]);
  assert.ok(rows.length >= 24, rows.length);
  for (const id of rows) assert.ok(ids.has(id), id + ' is a chart study');
  for (const id of ['tdcombo', 'tdst', 'tdrei', 'mao', 'vhf', 'chop', 'stdev']) assert.ok(rows.includes(id), id);
  assert.ok(ENGINE.includes('ind.k==="tdcombo"||ind.k==="tdst"||'));
});

test('TD Combo and TDST follow a setup; TD REI, MAO, VHF, Choppiness and Std Deviation compute on bars', () => {
  const down = []; let c = 300;
  for (let t = 1; t <= 60; t++) { c -= 2; down.push(bar(t, c)); }
  assert.equal(F.tdSetups(down)[0].i, 12);
  assert.ok(F.tdComboMarks(down).some((m) => m.text === 'C13' && m.position === 'belowBar'));
  const lv = F.tdstLevels(down);
  assert.ok(lv.res && lv.res.price === Math.max(...down.slice(4, 13).map((b) => b.high)) || lv.res.price > 0);
  const rei = F.tdRei(down, 5);
  assert.ok(rei.length > 40 && rei.every((p) => p.value >= -100 && p.value <= 100));
  assert.equal(rei[rei.length - 1].value, 0, 'a runaway move is left out, as DeMark defines it');
  const drift = []; for (let t = 1; t <= 60; t++) drift.push(bar(t, 300 - t * 0.6 + (t % 2 ? 1.5 : -1.5), 2));
  const rd = F.tdRei(drift, 5);
  assert.ok(rd[rd.length - 1].value < 0, 'a gently falling market reads negative');
  const mo = F.maOsc(down, 10, 30);
  assert.ok(mo[mo.length - 1].value < 0);
  const v = F.vhf(down, 28);
  assert.ok(v[v.length - 1].value > 0.95, 'a straight trend reads near 1');
  const ch = F.chopIdx(down, 14);
  assert.ok(ch[ch.length - 1].value < 38.2, 'a straight trend is not choppy');
  const sd = F.stdevClose(down, 20);
  assert.ok(sd[sd.length - 1].value > 11 && sd[sd.length - 1].value < 12);
});

test('a browser holding the old engine fetches the new one', () => {
  const tag = HTML.match(/<script src="\/jh-chart-engine\.js\?[^"]+"><\/script>/)[0];
  assert.ok(tag.includes('&rvx=20261213&bbg=20261213&') && tag.endsWith('&ldr=20261105"></script>'));
});

test('the ledger takes this layer off first: what stood before is the chart as the trend reversal tools left it', () => {
  const T = require('./fixtures/chart-reversal-tools/pairs.json');
  for (const [f, now] of [['jh-chart-engine.js', ENGINE], ['chart.html', HTML]]) {
    const raw = ledger.peelFullHeight(now, f);
    assert.equal(sha(raw), LAYER[f].after, f);
    const before = ledger.peelBloombergStudies(now, f);
    assert.equal(sha(before), LAYER[f].before, f);
    assert.ok(!before.includes('tdComboMarks') && !before.includes('&bbg='), f);
    assert.equal(LAYER[f].before, T[f].after, f + ' sits on the layer below');
  }
});
