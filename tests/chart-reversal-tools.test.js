'use strict';
// Khalid, 2026-12-13: "Add what would catch trend reversal under indicators." The chart gains TD Sequential 9 / 13 and Change of
// character marks on the price chart, a Williams VIX Fix (bottoms) window under it, and a TREND REVERSAL group in the Indicators
// menu that gathers every reversal study. The byte ledger (tests/fixtures/chart-reversal-tools/pairs.json) takes this layer off first.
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
const LAYER = require('./fixtures/chart-reversal-tools/pairs.json');

function grab(name) {
  const at = ENGINE.indexOf('  function ' + name + '(');
  assert.ok(at > 0, name);
  let i = ENGINE.indexOf('{', at), depth = 0;
  for (; i < ENGINE.length; i++) { if (ENGINE[i] === '{') depth++; else if (ENGINE[i] === '}' && --depth === 0) break; }
  return ENGINE.slice(at, i + 1);
}
const box = { UP: '#089981', DN: '#f23645' };
vm.createContext(box);
vm.runInContext(grab('tdSeqMarks') + grab('chochMarks') + grab('vixFix') + ';this.td=tdSeqMarks;this.ch=chochMarks;this.vf=vixFix;', box);
const bar = (t, c, spread) => ({ time: t, open: c, high: c + (spread || 1), low: c - (spread || 1), close: c });

test('the studies are listed under Reversal and in the Indicators menu', () => {
  assert.ok(ENGINE.includes('{id:"tdseq",n:"TD Sequential 9 / 13",c:"#f0b429",on:0,k:"tdseq",cat:"Reversal"}'));
  assert.ok(ENGINE.includes('{id:"choch",n:"Change of character",c:"#26c6da",on:0,k:"choch",cat:"Reversal"}'));
  assert.ok(ENGINE.includes('{id:"wvf",n:"Williams VIX Fix (bottoms)",on:0,cat:"Reversal",p:22,c:"#26c6da"}'));
  const menu = ENGINE.slice(ENGINE.indexOf('"<div class=lab>TREND REVERSAL</div>"'));
  for (const id of ['erev', 'erevs', 'tdseq', 'choch', 'wvf', 'rsidiv', 'pats', 'wyckoff', 'accum', 'distrib']) assert.ok(menu.slice(0, 900).includes('row("' + id + '"'), id);
  assert.ok(ENGINE.includes('ind.k==="tdseq"||ind.k==="choch"||'), 'marker studies draw no line of their own');
});

test('TD Sequential marks a 9 after nine closes below the close four bars earlier, and a 13 after the countdown', () => {
  const d = [];
  let c = 200;
  for (let t = 1; t <= 40; t++) { c -= 2; d.push(bar(t, c)); }
  const mk = box.td(d);
  const nine = mk.filter((m) => m.text === '9' || m.text === '9?');
  assert.ok(nine.length >= 1 && nine[0].time === 13 && nine[0].position === 'belowBar', JSON.stringify(nine[0]));
  const thirteen = mk.filter((m) => m.text === '13');
  assert.ok(thirteen.length >= 1 && thirteen[0].shape === 'arrowUp', 'a falling run completes a buy countdown');
  const up = d.map((b, i) => bar(b.time, 100 + i * 2));
  assert.ok(box.td(up).some((m) => (m.text === '9' || m.text === '9?') && m.position === 'aboveBar'));
});

test('Change of character marks the first close through a swing against the trend, once', () => {
  const closes = [100, 98, 96, 94, 92, 90, 93, 91, 88, 86, 84, 87, 85, 83, 81, 79, 82, 86, 90, 94, 98];
  const d = closes.map((c, i) => bar(i + 1, c, 0.5));
  const mk = box.ch(d);
  const ups = mk.filter((m) => m.text === 'CHoCH' && m.shape === 'arrowUp');
  assert.equal(ups.length, 1, JSON.stringify(mk));
  assert.ok(ups[0].time >= 18);
  assert.equal(box.ch(d.slice(0, 5)).length, 0);
});

test('the Williams VIX Fix lights panic lows', () => {
  const d = [];
  for (let t = 1; t <= 80; t++) d.push(bar(t, 100 + Math.sin(t) * 0.5, 0.5));
  d.push({ time: 81, open: 100, high: 100, low: 80, close: 82 });
  const w = box.vf(d, 22);
  assert.equal(w.length, d.length);
  assert.ok(w[80].hot && w[80].value > 15, JSON.stringify(w[80]));
  assert.ok(!w[50].hot);
});

test('a browser holding the old engine fetches the new one', () => {
  const tag = HTML.match(/<script src="\/jh-chart-engine\.js\?[^"]+"><\/script>/)[0];
  assert.ok(tag.includes('&mfg=20261212&rvx=20261213&') && tag.endsWith('&ldr=20261105"></script>'));
});

test('the ledger takes this layer off first: what stood before is the chart as the Manufacturing button left it', () => {
  const M = require('./fixtures/chart-manufacturing/pairs.json');
  for (const [f, now] of [['jh-chart-engine.js', ENGINE], ['chart.html', HTML]]) {
    const raw = ledger.peelBloombergStudies(now, f); // the Bloomberg studies layer (2026-12-13) sits on top of this one
    assert.equal(sha(raw), LAYER[f].after, f);
    const before = ledger.peelReversalTools(raw, f);
    assert.equal(sha(before), LAYER[f].before, f);
    assert.ok(!before.includes('tdSeqMarks') && !before.includes('&rvx='), f);
    assert.equal(LAYER[f].before, M[f].after, f + ' sits on the layer below');
  }
});
