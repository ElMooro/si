'use strict';
// Khalid, Jan 1 2027 01:07 UTC: "there has to be a better way to see early trend reversal on these indicators" (jh-chart-indturn.js)
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const T = require('../jh-chart-indturn.js');
const S = require('../jh-chart-spx.js');
const R = path.join(__dirname, '..');
const DAY = 86400, W = 7 * DAY, start = T.friday(1200);
// a level that swings on a slow wave with a little noise, 20 years of weekly readings
const t = [], v = []; let seed = 7; const rnd = () => (seed = (seed * 16807) % 2147483647) / 2147483647 - 0.5;
for (let i = 0; i < 1040; i++) { t.push(start + i * W); v.push(10 + i / 400 + 3 * Math.sin(i / 21) + rnd() * 0.25); }
const now = t[1039] + 2 * DAY;

test('a mark never moves or goes away as new weeks arrive, and nothing looks ahead', () => {
  const full = T.calc(t, v, 'pct', now), key = (m) => m.k + m.d + '@' + m.w;
  for (const cut of [600, 777, 901, 1000]) {
    const part = T.calc(t.slice(0, cut), v.slice(0, cut), 'pct', t[cut - 1] + 2 * DAY);
    assert.deepStrictEqual(part.marks.map(key), full.marks.filter((m) => m.w < cut).map(key), 'at week ' + cut);
    assert.deepStrictEqual(part.dir, full.dir.slice(0, cut));
  }
});

test('a Friday is judged only once its day is over', () => {
  const k = 500, upto = (s) => T.calc(t.slice(0, k + 1), v.slice(0, k + 1), 'pct', s).y.length;
  assert.equal(upto(t[k] + DAY / 2), k); assert.equal(upto(t[k] + DAY), k + 1);
});

test('on a swinging line the three signs come in order, far ahead of the zero line, and the forecast is right most of the time', () => {
  const r = T.calc(t, v, 'pct', now).record;
  assert.ok(r.turns > 8);
  assert.ok(r.early.lag <= r.sure.lag && r.sure.lag < r.zero.lag && r.early.missed === 0, JSON.stringify(r));
  assert.ok(r.likely[1] / r.likely[0] > 0.75, JSON.stringify(r.likely));
});

// the coordinator's look at his CCC window, Jan 1 2027 02:03 UTC: after wild years the smaller turns of calm ones were slept through
test('small turns after wild years still change the color within weeks, and each gets its arrow', () => {
  const x = []; for (let i = 0; i < 700; i++) { const a = i < 400 ? 40 : 6; x.push(a * Math.sin(i / 13)); }      // tops and bottoms about every 41 weeks
  const f = T.legs(x, T.usual(x), 1.5).flips, a = T.legs(x, T.usual(x), 2.5).flips, H = T.legs(x, x.map((_, i) => (i < 400 ? 40 : 6)), 1).flips.filter((h) => h.e > 470 && h.e < 650);
  assert.ok(H.length >= 4);
  for (const h of H) for (const [l, late] of [[f, 12], [a, 16]]) { const q = l.find((m) => m.d === h.d && m.w > h.e); assert.ok(q && q.w - h.e <= late, JSON.stringify([h, q])); }
  const flat = Array.from({ length: 700 }, (_, i) => Math.floor(i / 13) % 8 * (Math.floor(i / 104) % 2 ? 1 : -1));                     // a quarterly line stands still most weeks
  assert.ok(T.usual(flat).slice(200).every((v) => v > 0));
});

test('a window says its own record in plain sight, short on a phone', () => {
  const r = T.calc(t, v, 'pct', now), g = T.grade(r);
  assert.match(T.own(r), /own record, \d+ turns: color .*of \d+ false · arrow .*amber right \d+ of \d+ · old color/);
  assert.match(T.own(r, true), /^Here: color .+ of \d+ false$/); assert.ok(T.own(r, true).length < 40);
  assert.equal(r.record.early.bad, g.early.bad); assert.ok(g.turns === r.record.turns);
});

test('a year-ago value at or below zero gives a change, not a percent, and short histories give no call', () => {
  const r = T.calc(t, v.map((x) => x - 9), 'pct', now);
  assert.equal(r.pct, false);
  const s = T.calc(t.slice(0, 60), v.slice(0, 60), 'pct', t[59] + 2 * DAY);
  assert.ok(!s || s.now.k === 'none');
});

test('red is the bad way for the indicator, green the good way', () => {
  assert.equal(T.color(1, 1), T.color(-1, -1)); assert.equal(T.color(1, 1), '#ef5350'); assert.equal(T.color(1, -1), '#26a69a'); assert.equal(T.color(1, 0), '#26a69a');
  assert.equal(S.def('spccc').bad, 1);
});

test('the dotted line starts at the last point and runs three months on, in the chart\'s own steps', () => {
  const path_ = Array.from({ length: 13 }, (_, i) => i + 1);
  const wk = T.future([{ time: start, value: 0 }, { time: start + W, value: 0 }], path_);
  assert.equal(wk.length, 14); assert.equal(wk[13].time, start + 14 * W); assert.equal(wk[13].value, 13);
  const d = T.future([{ time: '2026-12-30', value: 0 }, { time: '2026-12-31', value: 0 }], path_);
  assert.equal(d[1].time, '2027-01-01'); assert.ok(d.every((p, i) => !i || p.time > d[i - 1].time)); assert.ok(d[d.length - 1].value > 12.9);
});

test('a window gets colors, marks and the chip once, from the line that carries it', () => {
  const r = T.calc(t, v, 'pct', now), pts = t.slice(60).map((x, i) => ({ time: x - 4 * DAY, value: r.y[i + 60] }));
  const made = [], series = {}, other = {}, pane = { querySelector: () => null };
  const go = (s) => T.apply({ pane, id: 'rsi', series: s, pts, raw: t.map((x, i) => ({ time: x - 4 * DAY, value: v[i] })), mode: 'pct', add: (o) => { const l = { o, setData(d) { l.d = d; }, createPriceLine(q) { l.q = q; } }; made.push(l); return l; } });
  global.window = undefined;
  const a = go(series);
  assert.ok(a && a.marks.length > 10 && new Set(a.pts.map((p) => p.color)).size >= 2);
  assert.ok(a.marks.every((m, i) => !i || m.time >= a.marks[i - 1].time));
  assert.equal(go(other), null, 'a second line of the same window is left alone');
  assert.equal(made.length, 1); assert.ok(made[0].q.price === made[0].d[made[0].d.length - 1].value && made[0].q.title === '');
  const empty = { pane: { querySelector: () => null }, id: 'rsi', series: {}, pts: pts.map((p) => ({ time: p.time })), raw: pts, mode: '' };
  assert.equal(T.apply(empty), null, 'the empty line the chart keeps in each window is not the indicator');
});

test('wired: the button, the two views, the S&P 500 box\'s own list and the day\'s document use the same rules', () => {
  const y = fs.readFileSync(path.join(R, 'jh-chart-indyoy.js'), 'utf8'), ui = fs.readFileSync(path.join(R, 'jh-fred-ui.js'), 'utf8');
  assert.ok(y.includes('tb.textContent = "Turns"') && y.includes('W.JHIndTurn.apply(') && ui.includes('/jh-chart-indturn.js?v='));
  const { build } = require('../scripts/spx_direction/turns.js');
  const g = { id: 'ccc_ytw', dates: t.map((x) => new Date(x * 1000).toISOString().slice(0, 10)), values: v };
  const d = build({ pg: { gauges: [g] } }, new Date(now * 1000).toISOString());
  assert.equal(d.rows.spccc.k, T.calc(t, v, 'pct', now).now.k);
  assert.ok(d.pooled.since || d.pooled.before);
  S._set({ tn: { week: d.week, rows: { spccc: Object.assign({}, d.rows.spccc, { k: 'likely', d: 1, w: d.week, y: 4.2, f: 9.1, p: 1 }), spni: { k: 'turned', d: 1, w: d.week - 9, y: 1, f: 2, p: 1 } }, pooled: { since: { likely: 83 }, before: { likely: 80 } } } });
  const h = S.menuHtml();
  assert.match(h, /Turning now/); assert.match(h, /1 for the worse/); assert.match(h, /data-turn='spccc'/); assert.match(h, /▲ up likely/);
  assert.ok(!h.includes("data-turn='spni'"), 'an old turn is no news');
  assert.ok(h.indexOf('Turning now') < h.indexOf('Company profits'));
});

// Khalid, Jan 1 2027 06:08 UTC: "All the arrow you put in the indicators are inconvenient bcs they hide the indicator"
test('nothing is drawn on an indicator line: marks, records and the names of two lines stand in the strip above the plot', () => {
  const y = fs.readFileSync(path.join(R, 'jh-chart-indyoy.js'), 'utf8'), t_ = fs.readFileSync(path.join(R, 'jh-chart-indturn.js'), 'utf8'), s = fs.readFileSync(path.join(R, 'jh-chart-spx.js'), 'utf8');
  const wrap = y.slice(y.indexOf('function wrapSeries('));
  assert.ok(wrap.indexOf('toLane(api, pane, s)') > 0 && wrap.indexOf('toLane(api, pane, s)') < wrap.indexOf('s.setMarkers.bind(s)'), 'every window\'s marks go to the strip before anything else binds them');
  assert.ok(!t_.includes('jhit-r{position:absolute') && !t_.includes('title: "in 3 months"'));
  assert.ok(s.includes('named ? "" : f.two[1]'));
  const said = {}, r = T.calc(t, v, 'pct', now), pts = t.slice(60).map((x, i) => ({ time: x - 4 * DAY, value: r.y[i + 60] }));
  const a = T.apply({ pane: { querySelector: () => null }, id: 'rsi', series: {}, pts, raw: t.map((x, i) => ({ time: x - 4 * DAY, value: v[i] })), mode: 'pct', info: (k, p) => { said[k] = p; }, add: null });
  assert.ok(a.marks.every((m) => /^Turn(ed)? (up|down)( likely)?, [A-Z][a-z]{2} \d{1,2}, \d{4}$/.test(m.tip)), a.marks[0].tip);
});
