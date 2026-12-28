'use strict';
// 2026-12-21, Khalid: "Add change from a year ago and year over year percentage change to Rs line vs SPy (rollover) indicator and all
// the other indicators". jh-chart-indyoy.js adds ΔYoY / %YoY to every indicator window of the main chart.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const vm = require('vm');
const R = path.join(__dirname, '..');
const SRC = fs.readFileSync(path.join(R, 'jh-chart-indyoy.js'), 'utf8');
const UI = fs.readFileSync(path.join(R, 'jh-fred-ui.js'), 'utf8');

function load() { const box = { window: {} }; box.window.window = box.window; vm.runInNewContext(SRC, box.window); return box.window.JHIndYoY; }
const D = (s) => Date.UTC(+s.slice(0, 4), +s.slice(5, 7) - 1, +s.slice(8, 10)) / 1000;
function daily(from, n, f) { const out = []; let t = D(from); for (let i = 0; i < n; i++) { out.push({ time: t, value: f(i, t) }); t += 86400; } return out; }

test('change and percent from the same date a year earlier', () => {
  const Y = load();
  const pts = daily('2024-01-01', 800, (i) => 100 + i);
  const r = Y.yoy(pts, 'chg');
  assert.equal(r.mode, 'chg');
  assert.equal(r.pts.length, pts.length, 'every input time is kept');
  assert.equal(r.pts[0].value, undefined, 'no year-ago value: blank');
  const i25 = pts.findIndex((p) => p.time === D('2025-03-01'));
  const i24 = pts.findIndex((p) => p.time === D('2024-03-01'));
  assert.equal(r.pts[i25].value, pts[i25].value - pts[i24].value);
  const p = Y.yoy(pts, 'pct');
  assert.equal(p.mode, 'pct');
  assert.ok(Math.abs(p.pts[i25].value - ((pts[i25].value / pts[i24].value - 1) * 100)) < 1e-9);
});

test('leap day goes back to Feb 28 and weekly bars find the last bar on or before the date', () => {
  const Y = load();
  assert.equal(Y.yearBack(D('2024-02-29')), D('2023-02-28'));
  const wk = []; let t = D('2023-01-02'); for (let i = 0; i < 120; i++) { wk.push({ time: t, value: 50 + i }); t += 7 * 86400; }
  const r = Y.yoy(wk, 'chg');
  const k = 60; // 2024-02-26; a year back is 2023-02-26, last bar on or before it is 2023-02-20 (index 7)
  assert.equal(r.pts[k].value, wk[k].value - wk[7].value);
});

test('a hole longer than a month a year back leaves the point blank', () => {
  const Y = load();
  const pts = daily('2024-01-01', 900, (i) => 10 + i).filter((p) => !(p.time >= D('2024-03-01') && p.time < D('2024-06-01')));
  const r = Y.yoy(pts, 'chg');
  const at = r.pts.find((p) => p.time === D('2025-05-20'));
  assert.equal(at.value, undefined);
  const ok = r.pts.find((p) => p.time === D('2025-06-10'));
  assert.equal(typeof ok.value, 'number');
});

test('percent falls back to change when the line is at or below zero a year back (MACD, CCI, ROC)', () => {
  const Y = load();
  const pts = daily('2023-01-01', 900, (i) => Math.sin(i / 30) * 5);
  const r = Y.yoy(pts, 'pct');
  assert.equal(r.mode, 'chg');
  assert.equal(r.fell, true);
});

test('histogram bars are coloured by the sign of the change; fixed guide lines are spotted', () => {
  const Y = load();
  const pts = daily('2024-01-01', 500, (i) => (i < 400 ? 5 : -5)).map((p) => ({ ...p, color: '#000' }));
  const r = Y.yoy(pts, 'chg');
  assert.equal(r.pts[450].color, '#f23645');
  assert.equal(r.pts[380].color, '#089981');
  assert.equal(Y.isConstant(daily('2024-01-01', 30, () => 70)), true);
  assert.equal(Y.isConstant(daily('2024-01-01', 30, (i) => i)), false);
  assert.equal(Y.isConstant([{ time: 1 }, { time: 2 }]), false, 'a padding series with no values is left alone');
});

test('the main chart loads it from jh-fred-ui (not on the second chart) and it patches through the main chart', () => {
  assert.ok(UI.includes("/jh-chart-indyoy.js?v="));
  assert.ok(/!PRO && !D\.querySelector\("script\[src\*='jh-chart-indyoy'\]"\)/.test(UI));
  assert.ok(SRC.includes('Object.getPrototypeOf(ch)') && SRC.includes('#oscwrap .osc[data-oid]'));
  assert.ok(SRC.includes('jhToggleIndicator'));
});

test('top marks use the rules the Bitcoin study picked, and the hover record matches its result', () => {
  const Y = load();
  const study = JSON.parse(fs.readFileSync(path.join(R, 'docs/audit/2026-12-21/yoy-tops-study.json'), 'utf8'));
  for (const m of ['pct', 'chg']) {
    const best = study.res[m].best;
    for (const k of ['L', 'q', 'W', 'f', 'zA', 'd', 'zB', 'cool']) assert.deepEqual(Y.TOPS[m][k], best[k], m + ' ' + k);
    const tr = study.res[m].train, te = study.res[m].test;
    assert.ok(Y.TOPS[m].record.includes(tr.hits + ' of ' + tr.tops), m + ' early-top hits in the hover');
    assert.ok(Y.TOPS[m].record.includes(tr.falseMarks + ' false mark'), m + ' early false marks in the hover');
    assert.ok(Y.TOPS[m].record.includes(te.falseMarks + ' false marks'), m + ' later false marks in the hover');
  }
  assert.deepEqual(study.btcTops, ['2011-06-08', '2013-12-04', '2017-12-16', '2019-06-26', '2021-11-08', '2025-10-06']);
});

test('a blow-off then a weaker new high give one red and one amber mark', () => {
  const Y = load();
  const D0 = D('2018-01-01'); const bars = []; const line = [];
  for (let i = 0; i < 1600; i++) {
    const t = D0 + i * 86400;
    const px = i < 700 ? 100 + i : i < 760 ? 800 - (i - 700) * 2 : i < 1300 ? 680 + (i - 760) * 0.4 : 900;
    const v = i < 680 ? i : i < 700 ? 680 : i < 760 ? 680 - (i - 700) * 10 : i < 1100 ? 80 + (i - 760) : i < 1300 ? 420 - (i - 1100) * 0.5 : 300;
    bars.push({ time: t, close: px }); line.push({ time: t, value: v });
  }
  const m = Y.tops(line, bars, { L: 30, q: 0.85, W: 1460, f: 0.25, zA: 0.3, d: 0.8, zB: 0.1, cool: 300 });
  assert.ok(m.some((x) => x.kind === 'roll'), JSON.stringify(m));
  assert.ok(m.every((x, i) => i === 0 || x.time - m[i - 1].time >= 300 * 86400), 'no two marks within the cool-off');
});

test('every indicator window gets a red R that clears its year-ago pick', () => {
  assert.ok(SRC.includes('data-jhiy", "reset"') || SRC.includes("setAttribute(\"data-jhiy\", \"reset\")"));
  assert.ok(/rb\.textContent = "R"/.test(SRC) && /jhiy-r\{color:#ff1744/.test(SRC));
});

test('red divergence shading uses the rule the study picked, and the hover record matches its result', () => {
  const Y = load();
  const st = JSON.parse(fs.readFileSync(path.join(R, 'docs/audit/2026-12-21/rs-divergence-study.json'), 'utf8'));
  for (const k of ['N', 'k', 'off']) assert.equal(Y.DIV[k], st.best[k], k);
  const p1 = (x) => (x * 100).toFixed(1) + '%';
  for (const v of [st.train.lag, st.train.baseLag, st.test.lag, st.test.baseLag, st.train.share, st.test.share]) assert.ok(Y.DIV.record.includes(p1(v)), p1(v));
  assert.ok(st.test.lag > st.test.baseLag && st.train.lag > st.train.baseLag, 'the edge points the same way in both periods');
});

test('price up while the RS line falls by more than the usual move switches the shading on, and it stays until one turns', () => {
  const Y = load();
  const D0 = D('2018-01-01'), bars = [], rs = [];
  for (let i = 0; i < 900; i++) {
    const t = D0 + i * 86400, wob = Math.sin(i / 3) * 0.01;
    const px = 100 * Math.exp(i < 600 ? wob : 0.002 * (i - 600) + wob);
    const r = 100 * Math.exp(i < 600 ? wob : -0.002 * (i - 600) + wob);
    bars.push({ time: t, close: px }); rs.push({ time: t, value: r });
  }
  const dv = Y.divergence(rs, bars, { N: 120, k: 0.4, off: 0 });
  assert.equal(dv.slice(0, 600).some((x) => x.on), false, 'no shading while both go sideways');
  assert.ok(dv.slice(700).every((x) => x.on), 'shaded once price keeps rising and the RS line keeps falling');
});

test('the RS line windows read 100 a year before the last bar, not 100 on the first shared day (Bitcoin read 832,236,797)', () => {
  const Y = load();
  const D0 = D('2010-07-19'), pts = [];
  for (let i = 0; i < 5000; i++) pts.push({ time: D0 + i * 86400, value: 100 * Math.exp(i * 0.004) });
  const rb = Y.rebase(pts), last = pts[pts.length - 1].time;
  const ago = rb.pts.filter((x) => x.time <= Y.yearBack(last)).pop();
  assert.ok(Math.abs(ago.value - 100) < 1e-9, 'a year back reads 100');
  assert.ok(rb.pts[rb.pts.length - 1].value < 1000, 'the last value is a sensible number');
  const r0 = pts[4999].value / pts[4000].value, r1 = rb.pts[4999].value / rb.pts[4000].value;
  assert.ok(Math.abs(r0 / r1 - 1) < 1e-12, 'the shape of the line is unchanged');
});

test('the indicator windows follow the price chart by date when it shows other points than the bars, the shading covers every bar and the roll arrows lose their words', () => {
  assert.ok(/subscribeVisibleLogicalRangeChange\(function \(\) \{ alignPanes\(\); \}\)/.test(SRC));
  assert.ok(/var pf = pidx\(tf\), pt = pidx\(tt\)/.test(SRC), 'maps the price chart dates to the windows by time');
  assert.ok(/minBarSpacing: Math\.max\(0\.001, need \* 0\.9\)/.test(SRC), 'windows may draw bars as thin as the price chart does in long views');
  assert.ok(/dense\.push\(onAt \?/.test(SRC), 'shading has a point on every bar of the window');
  assert.ok(/if \(x\.text\) \{ if \(t - prev >= gap\) prev = t; else o\.text = ""; \}/.test(SRC), 'RS roll words kept, thinned only where they would overlap');
  const ui = fs.readFileSync(path.join(R, 'jh-fred-ui.js'), 'utf8');
  assert.ok(ui.includes('jh-chart-indyoy.js?v=20261228'));
});

test('the RS line hover keeps the market top warning the chart wrote, with the 100 line in front, once', async () => {
  const box = { setTimeout: (f, ms) => (ms === 0 ? setTimeout(f, 0) : 0) }; box.window = box; vm.runInNewContext(SRC, box);
  const Y = box.JHIndYoY, ve = { textContent: '68.14', title: 'RS Line: Broad market vs S&P 500. Market on 2026-12-21: S&P 500 -6.2% from its 1-year high.' };
  const pane = { querySelector: () => ve };
  Y.fixReadout(pane, 101.5); await new Promise((r) => setTimeout(r, 5)); Y.fixReadout(pane, 101.5); await new Promise((r) => setTimeout(r, 5));
  assert.match(ve.title, /^RS line = 100 where it stood a year before the last bar/);
  assert.match(ve.title, /Market on 2026-12-21: S&P 500 -6\.2%/);
  assert.equal(ve.title.split('RS line = 100').length, 2);
  assert.match(ve.textContent, /^101\.50/);
});

test('the RS line window opens as the indicator: the red divergence is an add-on behind its own Div button, off until pressed', () => {
  const store = {};
  const box = { localStorage: { getItem: (k) => (k in store ? store[k] : null), setItem: (k, v) => { store[k] = String(v); } } };
  box.window = box; vm.runInNewContext(SRC, box);
  const Y = box.JHIndYoY;
  assert.equal(Y.divWanted('rsline'), false, 'off by default');
  Y.setDiv('rsline', true); assert.equal(Y.divWanted('rsline'), true);
  Y.setDiv('rsline', false); assert.equal(Y.divWanted('rsline'), false);
  assert.ok(/if \(!divWanted\(id\)\) \{ divState\[id\] = \{ off: true \}; return; \}/.test(SRC), 'no shading unless asked for');
  assert.ok(/db\.textContent = "Div"/.test(SRC) && /setDiv\(id, !divWanted\(id\)\); repaint\(id\);/.test(SRC), 'Div button toggles it');
});

// 2026-12-28, Khalid: "I should be able to make indicators fit by expanding them and contracting them in side numbers"
test('every indicator window lets its numbers be dragged, double-click fits, and a pinned 0-100 gauge fits its year-ago changes', () => {
  const src = fs.readFileSync(path.join(__dirname, '..', 'jh-chart-indyoy.js'), 'utf8');
  assert.match(src, /VERSION = "1\.5\.0"/);
  assert.ok(src.includes('function bindDrag') && src.includes('"dblclick"') && src.includes('"touchmove"') && src.includes('function setRange'));
  assert.ok(!src.includes('handleScale:'), 'the windows keep every lightweight-charts gesture off: they follow the price chart\'s dates');
  assert.ok(src.includes('autoscaleInfoProvider: function (base) { return base(); }'), 'year-ago view fits below zero');
  assert.ok(src.includes('sessionStorage.setItem(SCALEKEY'), 'the scale is kept for the session');
});
