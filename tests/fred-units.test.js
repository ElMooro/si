'use strict';
// Khalid, 2026-12-16 17:36 UTC: "On my main chart right next to the ticker name and time frame add: value, yoy%, and all these in
// units from the picture (make sure they actually work and they actually transform the data just like in fred chart) and below it
// add frequency just like in the picture and again make sure they work just like in fred. Add them to both my main chart and second
// chart". jh-fred-units.js is the math (checked against FRED's own output by ops 8114/8115), jh-fred-ui.js the two menus.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');

const R = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(R, f), 'utf8');
const F = require(path.join(R, 'jh-fred-units.js'));

const pts = (rows) => rows.map(([t, v]) => ({ time: t, value: v }));
const near = (a, b, dec) => Math.abs(a - b) <= 0.5 * Math.pow(10, -dec) + 1e-9;

/* ------------------------------------------------------------------ math */
test('FRED unit formulas on a quarterly series (n = 4)', () => {
  const q = pts([['2025-01-01', 100], ['2025-04-01', 102], ['2025-07-01', 101], ['2025-10-01', 104], ['2026-01-01', 110]]);
  const at = (unit) => F.compute(q, { unit }).points.map((p) => [p.time, +p.value.toFixed(6)]);
  assert.deepEqual(at('chg').slice(-1), [['2026-01-01', 6]]);
  assert.deepEqual(at('ch1'), [['2026-01-01', 10]]);
  assert.deepEqual(at('pch').slice(-1), [['2026-01-01', +((110 / 104 - 1) * 100).toFixed(6)]]);
  assert.deepEqual(at('pc1'), [['2026-01-01', 10]]);
  assert.deepEqual(at('pca').slice(-1), [['2026-01-01', +((Math.pow(110 / 104, 4) - 1) * 100).toFixed(6)]]);
  assert.deepEqual(at('cch').slice(-1), [['2026-01-01', +(Math.log(110 / 104) * 100).toFixed(6)]]);
  assert.deepEqual(at('cca').slice(-1), [['2026-01-01', +(Math.log(110 / 104) * 400).toFixed(6)]]);
  const idx = F.compute(q, { unit: 'idx', indexTime: '2025-07-01' }).points;
  assert.equal(idx[2].value, 100); assert.ok(near(idx[4].value, 110 / 101 * 100, 9));
  assert.equal(F.compute(q, {}).native.id, 'q');
});

test('a change needs the period just before it: the day after a holiday and the month after a missed release are left out, like FRED', () => {
  const d = pts([['2026-06-30', 1], ['2026-07-01', 2], ['2026-07-02', 3], ['2026-07-06', 4], ['2026-07-07', 5]]);
  assert.deepEqual(F.compute(d, { unit: 'chg' }).points.map((p) => p.time), ['2026-07-01', '2026-07-02', '2026-07-07']);
  const m = [];
  for (let y = 2024; y <= 2026; y++) for (let k = 1; k <= 12; k++) if (!(y === 2025 && k === 10)) m.push([y + '-' + String(k).padStart(2, '0') + '-01', 300 + y + k / 10]);
  const pc1 = F.compute(pts(m), { unit: 'pc1' }).points.map((p) => p.time);
  assert.ok(!pc1.includes('2026-10-01'), 'no year-ago base for October 2026');
  assert.ok(pc1.includes('2026-11-01'));
  const chg = F.compute(pts(m), { unit: 'chg' }).points.map((p) => p.time);
  assert.ok(!chg.includes('2025-11-01') && chg.includes('2025-12-01'));
});

test('frequency is rolled up first (average, sum, end of period), then the unit, with periods dated as FRED dates them', () => {
  const rows = [];
  for (let d = Date.UTC(2026, 0, 1); d <= Date.UTC(2026, 3, 30); d += 864e5) {
    const w = new Date(d).getUTCDay(); if (w === 0 || w === 6) continue;
    rows.push([new Date(d).toISOString().slice(0, 10), new Date(d).getUTCMonth() + 1]);
  }
  const avg = F.compute(pts(rows), { freq: 'm' });
  assert.equal(avg.native.id, 'd');
  assert.deepEqual(avg.points.map((p) => [p.time, p.value]), [['2026-01-01', 1], ['2026-02-01', 2], ['2026-03-01', 3], ['2026-04-01', 4]]);
  const sum = F.compute(pts(rows), { freq: 'm', method: 'sum' }).points;
  assert.equal(sum[0].value, 22); // 22 weekdays in January 2026
  const wk = F.compute(pts(rows), { freq: 'wef', method: 'eop' }).points;
  assert.equal(wk[0].time, '2026-01-09'); // weeks end on Friday and carry that date; the 2-day week ending Jan 2 is too thin, as on FRED
  const yoy = F.compute(pts(rows), { unit: 'pch', freq: 'm' }).points;
  assert.equal(yoy[0].time, '2026-02-01'); assert.ok(near(yoy[0].value, 100, 9)); // January 1 -> February 2: +100%
  assert.equal(F.compute(pts(rows), { freq: 'm' }).n, 12);
  assert.equal(F.compute(pts(rows), { freq: 'q' }).points[0].time, '2026-01-01');
});

test('a first or last period still filling is kept or left out as FRED does (ops 8115)', () => {
  const hol = new Set(['2026-07-03', '2026-09-07', '2026-10-12', '2026-11-11', '2026-11-26']);
  const biz = (from, to, skip) => { const r = []; for (let d = Date.parse(from); d <= Date.parse(to); d += 864e5) { const w = new Date(d).getUTCDay(); const t = new Date(d).toISOString().slice(0, 10); if (w === 0 || w === 6 || (skip && skip.has(t))) continue; r.push({ time: t, value: 1 }); } return r; };
  const lastOf = (p, f) => { const o = F.compute(p, { freq: f }).points; return o[o.length - 1].time; };
  // DGS10, data through Mon Dec 14 2026: December, Q4 and the week to Dec 18 left out; H2 and the year kept
  const dgs = biz('2025-01-01', '2026-12-14', hol);
  assert.deepEqual(['wef', 'm', 'q', 'sa', 'a'].map((f) => lastOf(dgs, f)), ['2026-12-11', '2026-11-01', '2026-07-01', '2026-07-01', '2026-01-01']);
  // SP500 through Tue Dec 15: Q4 kept
  assert.equal(lastOf(biz('2025-01-01', '2026-12-15', new Set(['2026-11-26'])), 'q'), '2026-10-01');
  // a 7-day series through Dec 15: the 4-day week kept, the half month left out
  const btc = []; for (let d = Date.parse('2025-01-01'); d <= Date.parse('2026-12-15'); d += 864e5) btc.push({ time: new Date(d).toISOString().slice(0, 10), value: 1 });
  assert.deepEqual(['wef', 'm', 'q'].map((f) => lastOf(btc, f)), ['2026-12-18', '2026-11-01', '2026-10-01']);
  // WALCL from Wed Dec 18 2002 to Dec 9 2026: 2002's thin periods and December 2026 left out, Q4 2026 kept
  const w = []; for (let d = Date.parse('2002-12-18'); d <= Date.parse('2026-12-09'); d += 7 * 864e5) w.push({ time: new Date(d).toISOString().slice(0, 10), value: 1 });
  for (const f of ['m', 'q', 'sa', 'a']) assert.equal(F.compute(w, { freq: f }).points[0].time.slice(0, 4), '2003', f);
  assert.deepEqual(['m', 'q'].map((f) => lastOf(w, f)), ['2026-11-01', '2026-10-01']);
  // CPI through November: Q4, H2 and 2026 all left out until complete
  const cpi = []; for (let y = 2020; y <= 2026; y++) for (let m = 1; m <= 12; m++) if (!(y === 2026 && m === 12)) cpi.push({ time: y + '-' + String(m).padStart(2, '0') + '-01', value: 1 });
  assert.deepEqual(['q', 'sa', 'a'].map((f) => lastOf(cpi, f)), ['2026-07-01', '2026-01-01', '2025-01-01']);
  assert.equal(F.compute(btc, { freq: 'm', partial: 'keep' }).points.slice(-1)[0].time, '2026-12-01');
  // ops 8881: FRED keeps a biweekly period still filling (DGS10 through Dec 15, WALCL through Dec 10: both end on Dec 21)
  assert.equal(lastOf(biz('2025-01-01', '2026-12-15', hol), 'bwem'), '2026-12-21');
  const w2 = w.concat([{ time: '2026-12-16', value: 1 }]).filter((x) => x.time <= '2026-12-10');
  assert.equal(lastOf(w2, 'bwem'), '2026-12-21');
});

test('Index to 100 after a roll-up rests on the period that holds the chosen date', () => {
  const w = []; let v = 100; for (let d = Date.parse('2002-12-18'); d <= Date.parse('2026-12-09'); d += 7 * 864e5) { w.push({ time: new Date(d).toISOString().slice(0, 10), value: v }); v *= 1.002; }
  const a = F.compute(w, { unit: 'idx', freq: 'a', indexTime: '2002-12-18' }).points;
  assert.deepEqual([a[0].time, a[0].value], ['2003-01-01', 100]); // 2002 is too thin, as on FRED, so the index starts at 2003
  const mid = F.compute(w, { unit: 'idx', freq: 'q', indexTime: '2010-05-19' }).points.find((p) => p.time === '2010-04-01');
  assert.equal(mid.value, 100);
});

test('only lower frequencies are offered, as on FRED', () => {
  const ids = (nat) => F.choices(nat).map((c) => c.id);
  assert.deepEqual(ids({ id: 'w', rank: 3 }), ['bwew', 'bwem', 'm', 'q', 'sa', 'a']);
  assert.deepEqual(ids({ id: 'm', rank: 5 }), ['q', 'sa', 'a']);
  assert.deepEqual(ids({ id: 'a', rank: 8 }), []);
  assert.ok(ids({ id: 'd', rank: 1 }).includes('wef'));
});

test('times stay in the chart\'s own kind (seconds, strings) after a roll-up', () => {
  const secs = [];
  for (let i = 0; i < 70; i++) secs.push({ time: Date.UTC(2026, 0, 1) / 1000 + i * 86400, value: i });
  const out = F.compute(secs, { freq: 'm', partial: 'keep' }).points;
  assert.equal(typeof out[0].time, 'number');
  assert.equal(out[1].time, Date.UTC(2026, 1, 1) / 1000);
});

/* ------------------------------------------------------------------ a small DOM for the menus */
class El {
  constructor(tag) { this.tagName = String(tag).toUpperCase(); this.children = []; this.parentNode = null; this.style = {}; this.attrs = {}; this._ls = {}; this._html = ''; this._text = ''; this.id = ''; this.type = ''; this.title = ''; this.value = '';
    const self = this; this.classList = { _s: new Set(), add(c) { this._s.add(c); }, remove(c) { this._s.delete(c); }, contains(c) { return this._s.has(c); }, toggle(c, on) { if (on === undefined) on = !this._s.has(c); if (on) this._s.add(c); else this._s.delete(c); return on; } };
    Object.defineProperty(this, 'className', { get() { return [...self.classList._s].join(' '); }, set(v) { self.classList._s = new Set(String(v).split(/\s+/).filter(Boolean)); } }); }
  setAttribute(k, v) { this.attrs[k] = String(v); } getAttribute(k) { return this.attrs[k] == null ? null : this.attrs[k]; }
  appendChild(c) { if (c.parentNode) c.parentNode.removeChild(c); c.parentNode = this; this.children.push(c); return c; }
  insertBefore(c, ref) { if (c.parentNode) c.parentNode.removeChild(c); c.parentNode = this; const i = ref ? this.children.indexOf(ref) : -1; if (i < 0) this.children.push(c); else this.children.splice(i, 0, c); return c; }
  removeChild(c) { const i = this.children.indexOf(c); if (i >= 0) this.children.splice(i, 1); c.parentNode = null; return c; }
  remove() { if (this.parentNode) this.parentNode.removeChild(this); }
  get previousSibling() { const p = this.parentNode; if (!p) return null; const i = p.children.indexOf(this); return i > 0 ? p.children[i - 1] : null; }
  get nextSibling() { const p = this.parentNode; if (!p) return null; const i = p.children.indexOf(this); return p.children[i + 1] || null; }
  set innerHTML(h) { this._html = h; this.children.forEach((c) => { c.parentNode = null; }); this.children = []; }
  get innerHTML() { return this._html; }
  set textContent(t) { this._text = t; this.children = []; } get textContent() { return this._text; }
  get isConnected() { let n = this; while (n.parentNode) n = n.parentNode; return n === DOC.documentElement; }
  addEventListener(t, f) { (this._ls[t] = this._ls[t] || []).push(f); }
  dispatch(t, extra) { const e = Object.assign({ type: t, target: this, preventDefault() {}, stopPropagation() {} }, extra || {}); (this._ls[t] || []).forEach((f) => f(e)); }
  contains(n) { while (n) { if (n === this) return true; n = n.parentNode; } return false; }
  closest() { return null; }
  getBoundingClientRect() { return { left: 10, top: 10, right: 60, bottom: 24, width: 50, height: 14 }; }
  get offsetWidth() { return 200; } get offsetHeight() { return 100; }
  querySelector(sel) { return this.querySelectorAll(sel)[0] || null; }
  querySelectorAll(sel) { const out = []; const m = sel.match(/^\.([\w-]+)$/); const walk = (n) => { n.children.forEach((c) => { if (m && c.classList.contains(m[1])) out.push(c); walk(c); }); }; walk(this); return out; }
}
let DOC;
function page(extra) {
  DOC = { documentElement: new El('html'), createElement: (t) => new El(t), addEventListener() {}, querySelector: () => null, querySelectorAll: () => [], getElementById: (id) => DOC._ids[id] || null, _ids: {} };
  DOC.head = DOC.documentElement.appendChild(new El('head')); DOC.body = DOC.documentElement.appendChild(new El('body'));
  const intervals = [], timeouts = [];
  const ctx = Object.assign({ Math, Date, Object, Array, String, Number, JSON, isFinite, isNaN, Map, Set, Promise, console,
    document: DOC, location: { pathname: '/chart.html' }, innerWidth: 1200, innerHeight: 800,
    setInterval: (f) => { intervals.push(f); return intervals.length; }, clearInterval() {}, setTimeout: (f) => { timeouts.push(f); return timeouts.length; }, clearTimeout() {},
    MutationObserver: class { constructor(cb) { this.cb = cb; } observe() {} }, JHFredUnits: F }, extra || {});
  ctx.window = ctx; ctx.globalThis = ctx;
  ctx.flush = () => { let g = 0; while (timeouts.length && g++ < 50) timeouts.shift()(); };
  return ctx;
}

test('main chart: Units sits on the ticker line, Frequency under it, and a pick sets a FRED view the engine draws', () => {
  const calls = [];
  const TX = { DEF: { yoy: { pct: true } }, change: (p, m) => 'engine:' + m };
  const ctx = page({ JHChartTransforms: TX, jhSetMode: (m) => { calls.push(m); return true; }, jhGetView: () => ({ mode: calls[calls.length - 1] || 'price' }) });
  const bars = [];
  for (let i = 0; i < 400; i++) { const t = Date.UTC(2025, 0, 1) / 1000 + i * 7 * 86400; bars.push({ time: t, close: 100 + i }); }
  ctx.lastBars = bars;
  const legend = new El('div'); legend.id = 'legend'; DOC.body.appendChild(legend); DOC._ids.legend = legend;
  const sym = legend.appendChild(new El('div')); sym.className = 'leg-sym';
  vm.runInNewContext(read('jh-fred-ui.js'), ctx);
  // nine FRED units become change modes; the engine's own modes still go to its own code
  for (const u of ['lin', 'chg', 'ch1', 'pch', 'pc1', 'pca', 'cch', 'cca', 'idx']) assert.ok(TX.DEF['fu_' + u] && TX.DEF['fu_' + u].fred, u);
  assert.equal(TX.change([], 'yoy'), 'engine:yoy');
  assert.equal(TX.DEF.fu_pc1.pct, true); assert.equal(TX.DEF.fu_chg.pct, false); assert.equal(TX.DEF.fu_idx.zero, 100);
  const unit = sym.querySelector('.jhfu-u'); assert.ok(unit, 'Units button on the ticker line');
  const row = legend.children[1]; assert.ok(row.classList.contains('jhfu-f'), 'Frequency row right under the ticker line');
  const [ub] = unit.children;
  assert.match(ub.innerHTML, /^Value/);
  // pick "Percent Change from Year Ago"
  ub.dispatch('click');
  const menu = DOC.body.children.find((c) => c.classList.contains('jhfu-m')); assert.ok(menu, 'menu opens');
  assert.match(menu.innerHTML, /Percent Change from Year Ago/); assert.match(menu.innerHTML, /Compounded Annual Rate of Change/); assert.match(menu.innerHTML, /Index \(Scale value to 100 for chosen date\)/);
  const btn = new El('button'); btn.attrs = { 'data-k': 'unit', 'data-v': 'pc1' }; btn.closest = () => btn;
  menu.dispatch('click', { target: btn });
  assert.equal(calls.pop(), 'fu_pc1');
  const out = TX.change(bars.map((b) => ({ time: b.time, value: b.close })), 'fu_pc1');
  assert.ok(out.length > 300 && near(out[out.length - 1].value, (499 / 447 - 1) * 100, 9), 'year-ago on the weekly grid');
  // then roll it up to monthly: the mode stays the FRED one and its label says so
  const fb = row.children.find((c) => c.classList.contains('jhfu-b')); fb.dispatch('click');   // the row's eye (Dec 20) sits before it
  const menu2 = DOC.body.children.find((c) => c.classList.contains('jhfu-m'));
  assert.match(menu2.innerHTML, /Weekly, Ending .* \(native\)/); assert.match(menu2.innerHTML, /Monthly/); assert.doesNotMatch(menu2.innerHTML, /Weekly, Ending Friday</);
  const b2 = new El('button'); b2.attrs = { 'data-k': 'freq', 'data-v': 'm' }; b2.closest = () => b2;
  menu2.dispatch('click', { target: b2 });
  assert.equal(calls.pop(), 'fu_pc1');
  assert.equal(TX.DEF.fu_pc1.label, 'YoY % · Monthly');
  const mo = TX.change(bars.map((b) => ({ time: b.time, value: b.close })), 'fu_pc1');
  assert.equal(new Date(mo[0].time * 1000).getUTCDate(), 1, 'monthly periods dated on the 1st');
  // back to Levels at the native frequency = the plain price view
  ctx.jhFredUnits.set({ unit: 'lin', freq: '' });
  assert.equal(calls.pop(), 'price');
});

test('main chart: one-click icons beside Units set change from a year ago, % from a year ago and W/B/M/Q/S/A, and a second click undoes', () => {
  const calls = [];
  const TX = { DEF: {}, change: (p, m) => 'engine:' + m };
  const ctx = page({ JHChartTransforms: TX, jhSetMode: (m) => { calls.push(m); return true; }, jhGetView: () => ({ mode: calls[calls.length - 1] || 'price' }) });
  const bars = [];
  for (let i = 0; i < 900; i++) { const t = Date.UTC(2023, 0, 2) / 1000 + i * 86400; bars.push({ time: t, close: 100 + i }); }
  ctx.lastBars = bars;
  const legend = new El('div'); legend.id = 'legend'; DOC.body.appendChild(legend); DOC._ids.legend = legend;
  const sym = legend.appendChild(new El('div')); sym.className = 'leg-sym';
  vm.runInNewContext(read('jh-fred-ui.js'), ctx);
  const unit = sym.querySelector('.jhfu-u');
  const strip = unit.querySelector('.jhfu-q'); assert.ok(strip, 'icons sit on the ticker line beside Units');
  const icons = strip.children.filter((c) => c.attrs && c.attrs['data-q']);
  assert.deepEqual(icons.map((b) => b.attrs['data-q']), ['unit:ch1', 'unit:pc1', 'unit:cop', 'unit:zsc', 'unit:yzs', 'freq:wem', 'freq:bwem', 'freq:m', 'freq:q', 'freq:sa', 'freq:a', 'x:reset']);
  assert.deepEqual(icons.map((b) => b.textContent), ['\u0394YoY', '%YoY', 'Copp', 'Z', 'YoY Z', 'W', 'B', 'M', 'Q', 'S', 'A', 'R']);   // Dec 27: Copp beside YoY and %YoY; Dec 28: Z and YoY Z after it
  // both drop menus are still there
  assert.ok(unit.children[0].title.startsWith('Units'), 'Units menu kept');
  assert.ok(legend.children[1].classList.contains('jhfu-f'), 'Frequency menu row kept');
  const by = (q) => icons.find((b) => b.attrs['data-q'] === q);
  by('unit:pc1').dispatch('click');
  assert.equal(calls.pop(), 'fu_pc1'); assert.equal(ctx.jhFredUnits.get().unit, 'pc1');
  by('unit:ch1').dispatch('click');
  assert.equal(calls.pop(), 'fu_ch1');
  by('freq:wem').dispatch('click');
  assert.equal(ctx.jhFredUnits.get().freq, 'wem'); assert.equal(TX.DEF.fu_ch1.label, 'Chg yr ago · Weekly, Ending Monday');
  const wk = TX.change(bars.map((b) => ({ time: b.time, value: b.close })), 'fu_ch1');
  assert.equal(new Date(wk[wk.length - 1].time * 1000).getUTCDay(), 1, 'weekly periods end on a Monday');
  by('freq:bwem').dispatch('click'); assert.equal(ctx.jhFredUnits.get().freq, 'bwem');
  for (const f of ['m', 'q', 'sa', 'a']) { by('freq:' + f).dispatch('click'); assert.equal(ctx.jhFredUnits.get().freq, f); }
  by('freq:a').dispatch('click'); assert.equal(ctx.jhFredUnits.get().freq, '', 'second click goes back to the native frequency');
  by('unit:ch1').dispatch('click'); assert.equal(ctx.jhFredUnits.get().unit, 'lin');
  assert.equal(calls.pop(), 'price', 'Levels at the native frequency is the plain price view');
  // a weekly series cannot be rolled to another weekly: W stays dim and does nothing, B..A stay live
  const wkBars = []; for (let i = 0; i < 300; i++) wkBars.push({ time: Date.UTC(2020, 0, 1) / 1000 + i * 7 * 86400, close: 50 + i });
  ctx.lastBars = wkBars; ctx.flush();
  sym.children.length; // ensure() repaints on the next sweep
  const st = () => Object.fromEntries(ctx.jhFredUnits.quick().map((x) => [x.q, x]));
  by('freq:wem').dispatch('click'); assert.equal(ctx.jhFredUnits.get().freq, '', 'W on weekly data changes nothing');
  assert.equal(st()['freq:wem'].off, true); assert.equal(st()['freq:bwem'].off, false);
});

test('pro views: 3M/6M annualized, z-score, percentile to date and drawdown from the record high (2026-12-17)', () => {
  const m = [];
  let v = 100;
  for (let i = 0; i < 60; i++) { v *= i === 40 ? 0.8 : 1.01; m.push([new Date(Date.UTC(2020, i, 1)).toISOString().slice(0, 10), v]); }
  const P = pts(m);
  const c3 = F.compute(P, { unit: 'c3a' }).points; const last = m[m.length - 1][1], base3 = m[m.length - 4][1], base6 = m[m.length - 7][1];
  assert.ok(near(c3[c3.length - 1].value, (Math.pow(last / base3, 4) - 1) * 100, 9));
  assert.equal(c3[0].time, m[3][0], 'starts once three months exist');
  const c6 = F.compute(P, { unit: 'c6a' }).points; assert.ok(near(c6[c6.length - 1].value, (Math.pow(last / base6, 2) - 1) * 100, 9));
  assert.equal(F.compute(P, { unit: 'zsc' }).points.length, 0, 'Z needs 5 years of history (Dec 28: to date)');
  const pc = F.compute(P, { unit: 'pct' }).points; assert.equal(pc.length, 41, 'from the 20th point');
  assert.equal(pc[0].value, 100, 'a rising series sits at the top of its own past');
  const dd = F.compute(P, { unit: 'ddh' }).points; assert.equal(dd[39].value, 0); assert.ok(near(dd[40].value, -20, 9), 'the 20% fall shows as -20%');
  // monthly roll-up first, then the view, like the FRED units
  const d = []; for (let i = 0; i < 800; i++) d.push({ time: Date.UTC(2023, 0, 2) / 1000 + i * 86400, value: 100 + i });
  const r = F.compute(d, { unit: 'c3a', freq: 'm' }); assert.equal(r.freq, 'm'); assert.ok(r.points.length > 20);
  const rd = F.compute(d, { unit: 'c3a' }).points; const lastD = rd[rd.length - 1];
  assert.ok(lastD.value > 0 && lastD.base_time === d[d.length - 92].time, 'daily data compares with 91 days back');
  assert.equal(F.UNITS.length, 9, 'FRED\'s own nine units stay as they were');
  assert.deepEqual(F.PRO_UNITS.map((u) => u[0]).slice(0, 5), ['c3a', 'c6a', 'zsc', 'pct', 'ddh']);   // Dec 18: the four YoY turn views follow (own test below)
});

test('main chart: pro icons on the frequency row (3M 6M Z %ile DD | Log Rec), Units menu lists them, nothing on the second chart', () => {
  const calls = [], scales = [];
  let scale = 0;
  const TX = { DEF: {}, change: (p, m) => 'engine:' + m };
  const ctx = page({ JHChartTransforms: TX, jhSetMode: (m) => { calls.push(m); return true; }, jhSetScale: (s) => { scale = s; scales.push(s); },
    jhGetView: () => ({ mode: calls[calls.length - 1] || 'price', scale, tf: '1d' }) });
  const bars = []; for (let i = 0; i < 900; i++) bars.push({ time: Date.UTC(2023, 0, 2) / 1000 + i * 86400, close: 100 + i });
  ctx.lastBars = bars;
  const legend = new El('div'); legend.id = 'legend'; DOC.body.appendChild(legend); DOC._ids.legend = legend;
  const sym = legend.appendChild(new El('div')); sym.className = 'leg-sym';
  vm.runInNewContext(read('jh-fred-ui.js'), ctx);
  const row = legend.children[1]; assert.ok(row.classList.contains('jhfu-f'));
  const pro = row.children.find((c) => c.classList && c.classList.contains('jhfu-p')); assert.ok(pro, 'pro strip on the frequency row');
  const icons = pro.children.filter((c) => c.attrs && c.attrs['data-q']);
  assert.deepEqual(icons.map((b) => b.textContent), ['3M', '6M', '%ile', 'DD', 'Log', 'Inv', 'Rec']);   // Dec 28: Z moved beside Copp on the ticker line; Inv (invert scale) after Log
  const by = (q) => icons.find((b) => b.attrs['data-q'] === q);
  const zB = sym.querySelector('.jhfu-u').querySelector('.jhfu-q').children.find((c) => c.attrs && c.attrs['data-q'] === 'unit:zsc');   // Dec 28: on the ticker line
  zB.dispatch('click'); assert.equal(calls.pop(), 'fu_zsc'); assert.deepEqual([...TX.DEF.fu_zsc.lines], [-2, 2], 'lines at -2 and +2');
  for (const u of ['c3a', 'c6a', 'pct', 'ddh']) {
    by('unit:' + u).dispatch('click'); assert.equal(calls.pop(), 'fu_' + u);
    const out = TX.change(bars.map((b) => ({ time: b.time, value: b.close })), 'fu_' + u);
    assert.ok(Array.isArray(out) && out.length > 100, u + ' draws');
  }
  assert.equal(TX.DEF.fu_pct.zero, 50); assert.equal(TX.DEF.fu_zsc.zero, 0); assert.equal(TX.DEF.fu_ddh.pct, true);
  by('unit:ddh').dispatch('click'); assert.equal(calls.pop(), 'price', 'a second click goes back to the price');
  by('x:log').dispatch('click'); assert.equal(scale, 1); by('x:log').dispatch('click'); assert.equal(scale, 0);
  assert.equal(ctx.jhFredUnits.rec().on, false, 'recession bands start off');
  assert.equal(ctx.jhFredUnits.rec().periods, 12, 'NBER list until FRED USREC answers');
  // the Units menu keeps FRED's nine and adds the pro views under their own heading
  let menu = null; const body = DOC.body, add = body.appendChild.bind(body);
  body.appendChild = (c) => { if (c.className === 'jhfu-m') menu = c; return add(c); };
  sym.querySelector('.jhfu-u').children[0].dispatch('click');
  assert.ok(menu && /Pro views/.test(menu.innerHTML));
  assert.equal((menu.innerHTML.match(/data-k=unit data-v=/g) || []).length, 9);
  assert.equal((menu.innerHTML.match(/data-pro=1/g) || []).length, 9);   // 5 pro views + Dec 18's 4 YoY turn views
});

test('main chart: the icon views show the whole record, and a red R puts the candles back exactly as they were (2026-12-17)', () => {
  const calls = [];
  let scale = 0, kind = 'candles', mode = 'price';
  const opts = { minBarSpacing: 0.5 }; let range = { from: 8367, to: 8532 }; const fits = [], ranges = [];
  const TS = { options: () => Object.assign({}, opts), applyOptions: (o) => Object.assign(opts, o), fitContent: () => { fits.push(opts.minBarSpacing); range = { from: -2, to: 8532 }; },
    getVisibleLogicalRange: () => Object.assign({}, range), setVisibleLogicalRange: (r) => { range = Object.assign({}, r); ranges.push(r); } };
  const TX = { DEF: {}, change: (p, m) => 'engine:' + m };
  const ctx = page({ JHChartTransforms: TX, jhSetMode: (m) => { calls.push(m); mode = m; return true; }, jhSetScale: (s) => { scale = s; }, jhSetKind: (k) => { kind = k; },
    jhGetView: () => ({ symbol: 'SPY', tf: '1d', kind, mode, scale }), jhDeskChart: { timeScale: () => TS },
    fetch: () => new Promise(() => {}) });
  const bars = []; for (let i = 0; i < 900; i++) bars.push({ time: Date.UTC(2023, 0, 2) / 1000 + i * 86400, close: 100 + i });
  ctx.lastBars = bars;
  const legend = new El('div'); legend.id = 'legend'; DOC.body.appendChild(legend); DOC._ids.legend = legend;
  const sym = legend.appendChild(new El('div')); sym.className = 'leg-sym';
  vm.runInNewContext(read('jh-fred-ui.js'), ctx);
  const q = (k) => { const all = []; const walk = (n) => n.children.forEach((c) => { if (c.attrs && c.attrs['data-q'] === k) all.push(c); walk(c); }); walk(legend); return all[0]; };
  const R = q('x:reset'); assert.ok(R && R.classList.contains('jhfu-r'), 'R sits after A and is red');
  assert.equal(R.textContent, 'R'); assert.ok(/Reset/.test(R.title));
  // he zoomed into the last bars and drew candles; then clicks %YoY, Log, Rec and a frequency
  q('unit:pc1').dispatch('click'); ctx.flush();
  assert.equal(mode, 'fu_pc1');
  assert.ok(opts.minBarSpacing < 0.01, 'the floor drops so every bar fits');
  assert.ok(fits.length >= 1 && fits.every((m) => m < 0.01), 'the whole record is fitted');
  assert.deepEqual(range, { from: -2, to: 8532 });
  const snap = ctx.jhFredUnits.snapshot();
  assert.deepEqual(snap.range, { from: 8367, to: 8532 }, 'the view before the first icon is kept');
  assert.equal(snap.kind, 'candles'); assert.equal(snap.mode, 'price'); assert.equal(snap.minBar, 0.5);
  q('x:log').dispatch('click'); assert.equal(scale, 1);
  q('x:rec').dispatch('click'); assert.equal(ctx.jhFredUnits.rec().on, true);
  q('freq:m').dispatch('click'); ctx.flush(); assert.equal(ctx.jhFredUnits.get().freq, 'm');
  kind = 'line';
  assert.deepEqual(ctx.jhFredUnits.snapshot().range, { from: 8367, to: 8532 }, 'later clicks keep the first snapshot');
  // R
  R.dispatch('click'); ctx.flush();
  assert.equal(mode, 'price'); assert.equal(kind, 'candles'); assert.equal(scale, 0);
  assert.equal(ctx.jhFredUnits.rec().on, false);
  assert.equal(opts.minBarSpacing, 0.5, 'the normal floor is back');
  assert.deepEqual(range, { from: 8367, to: 8532 }, 'the same bars are on screen as before');
  assert.deepEqual(ctx.jhFredUnits.get(), { unit: 'lin', freq: '', method: 'avg', indexDay: null });
  assert.equal(ctx.jhFredUnits.snapshot(), null);
  // a second round snapshots afresh; turning the last icon off by hand puts the normal floor back
  range = { from: 100, to: 200 };
  q('unit:ch1').dispatch('click'); ctx.flush(); assert.ok(opts.minBarSpacing < 0.01);
  q('unit:ch1').dispatch('click'); ctx.flush(); assert.equal(mode, 'price'); assert.equal(opts.minBarSpacing, 0.5);
  R.dispatch('click'); ctx.flush(); assert.deepEqual(range, { from: 100, to: 200 });
  // R with nothing clicked leaves the chart alone
  const before = calls.length; R.dispatch('click'); ctx.flush(); assert.equal(mode, 'price'); assert.ok(calls.length >= before);
});

test('second chart: hides the price series and draws the transformed line on the same axis, and puts it back for Levels', () => {
  const made = [];
  function chart() {
    const series = [];
    const ch = { removed: [], priceScale: () => ({ _o: { mode: 1 }, options() { return this._o; }, applyOptions(o) { Object.assign(this._o, o); } }), removeSeries(s) { ch.removed.push(s); } };
    for (const k of ['addCandlestickSeries', 'addBarSeries', 'addLineSeries', 'addAreaSeries', 'addBaselineSeries', 'addHistogramSeries']) {
      ch[k] = (o) => { const s = { k, o: o || {}, data: null, vis: true, lines: [], setData(d) { this.data = d; }, applyOptions(x) { if ('visible' in x) this.vis = x.visible; }, createPriceLine(l) { this.lines.push(l); } }; series.push(s); return s; };
    }
    ch.series = series; made.push(ch); return ch;
  }
  const NativeChart = { createChart: () => chart(), render() {} };
  const ctx = page({ NativeChart, State: { activeTicker: 'WALCL', activeChartPane: 0 }, location: { pathname: '/chart-pro.html' } });
  const cont = new El('div'); cont.id = 'tv-container-0'; DOC.body.appendChild(cont);
  const head = cont.appendChild(new El('div')); head.className = 'native-chart-head';
  head.appendChild(new El('div')).className = 'nch-sym'; head.appendChild(new El('div')).className = 'nch-meta';
  ctx.document.querySelectorAll = (sel) => (/tv-container/.test(sel) ? [cont] : []);
  DOC._ids['tv-container-0'] = cont;
  vm.runInNewContext('var NativeChart = window.NativeChart, State = window.State;\n' + read('jh-fred-ui.js'), ctx);
  const el = new El('div'); el.id = 'nch-chart-0'; el.closest = () => cont; cont.appendChild(el);
  const ch = ctx.NativeChart.createChart(el, {});
  const main = ch.addCandlestickSeries({}); const ma = ch.addLineSeries({}); const vol = ch.addHistogramSeries({ priceScaleId: 'vol' });
  const rows = []; for (let i = 0; i < 120; i++) rows.push({ time: new Date(Date.UTC(2024, 0, 3) + i * 7 * 864e5).toISOString().slice(0, 10), open: 1, high: 1, low: 1, close: 100 + i });
  main.setData(rows); ctx.flush();
  assert.ok(head.querySelector('.jhfu-u'), 'Units button in the header');
  ctx.jhFredUnits.set({ unit: 'pc1' });
  assert.equal(main.vis, false); assert.equal(ma.vis, false); assert.equal(vol.vis, true, 'volume keeps its own scale');
  const fu = ch.series[ch.series.length - 1];
  assert.equal(fu.k, 'addLineSeries'); assert.equal(fu.data.length, 120 - 52);
  assert.ok(near(fu.data[fu.data.length - 1].value, (219 / 167 - 1) * 100, 9));
  assert.deepEqual(fu.lines.map((l) => l.price), [0]);
  ctx.jhFredUnits.set({ unit: 'lin', freq: '' });
  assert.equal(main.vis, true); assert.equal(ma.vis, true); assert.ok(ch.removed.includes(fu));
});

test('both pages load it: chart.html after the engine, chart-pro through its helper list', () => {
  const html = read('chart.html');
  assert.match(html, /<script src="\/jh-fred-units\.js\?v=[^"]+"><\/script><script src="\/jh-fred-ui\.js\?v=[^"]+" defer><\/script>/);
  assert.match(read('jh-chart-pro-dock.js'), /"jh-fred-ui"/);
  const eng = read('jh-chart-engine.js');
  assert.match(eng, /function chgLabel\(m\)/);
  assert.match(eng, /window\.jhSetMode=function\(m\)\{[^\n]*typeof fredDef==="function"&&fredDef\(m\)/);
});

test('the engine layer is ledgered on top of the chart tool bars and comes off cleanly', () => {
  const ledger = require('./helpers/chart-macro-line-preservation.cjs');
  const crypto = require('node:crypto');
  const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
  const L = require('./fixtures/chart-fred-units/pairs.json');
  for (const f of ['jh-chart-engine.js', 'chart.html']) {
    const raw = ledger.peelVolumeAxis(read(f), f); /* the volume axis layer (Dec 16) sits on top */
    assert.equal(sha(raw), L[f].after, f);
    assert.equal(sha(ledger.peelFredUnits(raw, f)), L[f].before, f);
  }
});

test('YoY turn views (Dec 18): acceleration, monthly Coppock, 3M minus YoY, YoY z-score to date; icons on a Turns line under the year-ago icons', () => {
  const zlib = require('zlib');
  const b = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, '..', 'aws/ops/reports/8011-pattern-bars.json.gz')))).bars['^GSPC'];
  const P = b.t.map((t, i) => ({ time: t * 86400, value: b.c[i] }));
  assert.deepEqual(F.PRO_UNITS.map((u) => u[0]).slice(5), ['yac', 'cop', 'c3y', 'yzs']);
  // monthly Coppock matches the study's month-end values (S&P 500, Oct and Nov 2026: 38.99, 34.98)
  const cm = F.compute(P, { unit: 'cop', freq: 'm', method: 'eop' }).points;
  assert.ok(near(cm[cm.length - 2].value, 38.99, 2) && near(cm[cm.length - 1].value, 34.98, 2), cm.slice(-3).map((p) => p.value).join(','));
  const y = F.compute(P, { unit: 'pc1' }).points, ya = F.compute(P, { unit: 'yac' }).points, c3y = F.compute(P, { unit: 'c3y' }).points, c3 = F.compute(P, { unit: 'c3a' }).points;
  const at = (arr, t) => arr.find((p) => p.time === t);
  const t = ya[ya.length - 1].time, back = new Date(t * 1000); back.setUTCDate(back.getUTCDate() - Math.round(3 * 30.44));
  const y3 = y.filter((p) => p.time <= back.getTime() / 1000).pop();
  assert.ok(near(ya[ya.length - 1].value, at(y, t).value - y3.value, 9), 'YoY now minus YoY about 3 months back');
  const tc = c3y[c3y.length - 1].time; assert.ok(near(c3y[c3y.length - 1].value, at(c3, tc).value - at(y, tc).value, 9));
  // z-score to date: no look-ahead (cutting the series leaves earlier values unchanged), starts after 5 years of YoY
  const z = F.compute(P, { unit: 'yzs' }).points, cut = P.filter((p) => p.time < Date.UTC(2008, 0, 1) / 1000), zc = F.compute(cut, { unit: 'yzs' }).points;
  assert.ok(near(zc[zc.length - 1].value, at(z, zc[zc.length - 1].time).value, 9));
  assert.ok(z[0].time - y[0].time >= 1826 * 86400);
  // intraday series get nothing (a year change needs a year)
  const intr = []; for (let i = 0; i < 500; i++) intr.push({ time: 1.7e9 + i * 3600, value: 100 + i });
  assert.equal(F.compute(intr, { unit: 'yac' }).points.length, 0);
  // the Turns line sits first in the frequency row (right under the ticker's year-ago icons), titles carry the record
  const calls = [], tog = [];
  const TX = { DEF: {}, change: (p, m) => 'engine:' + m };
  let on = false;
  const ctx = page({ JHChartTransforms: TX, jhSetMode: (m) => { calls.push(m); return true; }, jhGetView: () => ({ mode: calls[calls.length - 1] || 'price', scale: 0, tf: '1d' }),
    jhIndicatorOn: () => on, jhToggleIndicator: (id, v) => { tog.push([id, v]); on = v; } });
  ctx.lastBars = P.slice(-3000).map((p) => ({ time: p.time, close: p.value }));
  const legend = new El('div'); legend.id = 'legend'; DOC.body.appendChild(legend); DOC._ids.legend = legend;
  legend.appendChild(new El('div')).className = 'leg-sym';
  vm.runInNewContext(read('jh-fred-ui.js'), ctx);
  const row = legend.children[1]; assert.ok(row.classList.contains('jhfu-f'));
  const turns = row.children.find((c) => c.classList && c.classList.contains('jhfu-t')); assert.ok(turns, 'Turns line in the row');
  assert.ok(/row.insertBefore\(tl, row.firstChild\)/.test(read('jh-fred-ui.js')), 'placed first in the row, right under the ticker line');
  const icons = turns.children.filter((c) => c.attrs && c.attrs['data-q']);
  assert.deepEqual(icons.map((b) => b.textContent), ['Accel', '3M\u2212Y', 'Fcst']);   // Dec 27: Copp moved beside YoY and %YoY; Dec 28: YoY Z too
  for (const b of icons) assert.ok(/Tested since 1996/.test(b.title) && /\b(2011-2026|after 2010)\b/.test(b.title), b.textContent);
  const qrow = legend.children[0].querySelector('.jhfu-u').querySelector('.jhfu-q').children, onTicker = (u) => qrow.find((c) => c.attrs && c.attrs['data-q'] === 'unit:' + u);
  for (const u of ['yac', 'cop', 'c3y', 'yzs']) {
    (u === 'cop' || u === 'yzs' ? onTicker(u) : icons.find((b) => b.attrs['data-q'] === 'unit:' + u)).dispatch('click'); assert.equal(calls.pop(), 'fu_' + u);
    const out = TX.change(ctx.lastBars.map((x) => ({ time: x.time, value: x.close })), 'fu_' + u);
    assert.ok(Array.isArray(out) && out.length > 100, u + ' draws');
    assert.equal(TX.DEF['fu_' + u].signed, true); assert.equal(TX.DEF['fu_' + u].zero, 0);
  }
  icons.find((b) => b.attrs['data-q'] === 'x:yoyf').dispatch('click');
  assert.deepEqual(tog.pop(), ['xyoy', true], 'Fcst turns the YoY turn forecast pane on');
});

test('Fcst on a FRED (observation) chart, which shows no indicator panes: switches the line to YoY % and writes the forecast beside the icons', () => {
  const zlib = require('zlib');
  const b = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(__dirname, '..', 'aws/ops/reports/8011-pattern-bars.json.gz')))).bars['^GSPC'];
  const monthly = []; for (let i = 0; i < b.t.length; i++) { const d = new Date(b.t[i] * 86400000).toISOString(), nx = b.t[i + 1] != null ? new Date(b.t[i + 1] * 86400000).toISOString() : ''; if (d.slice(0, 7) !== nx.slice(0, 7)) monthly.push({ time: Date.parse(d.slice(0, 7) + '-01T00:00:00Z') / 1000, close: b.c[i] }); }
  const calls = [], tog = [];
  const ctx = page({ JHChartTransforms: { DEF: {}, change: (p, m) => 'engine:' + m }, jhSetMode: (m) => { calls.push(m); return true; },
    jhGetView: () => ({ mode: calls[calls.length - 1] || 'price', scale: 0, tf: '1d' }), jhIndicatorOn: () => false, jhToggleIndicator: (id, v) => tog.push([id, v]),
    jhChartEvidence: { observations: { contract: 'chart-observations.v1' } }, JHYoYTurn: require('../jh-chart-yoyturn.js') });
  ctx.lastBars = monthly;
  const legend = new El('div'); legend.id = 'legend'; DOC.body.appendChild(legend); DOC._ids.legend = legend;
  legend.appendChild(new El('div')).className = 'leg-sym';
  vm.runInNewContext(read('jh-fred-ui.js'), ctx);
  const turns = legend.children[1].children.find((c) => c.classList && c.classList.contains('jhfu-t'));
  turns.children.find((c) => c.attrs && c.attrs['data-q'] === 'x:yoyf').dispatch('click');
  assert.equal(calls.pop(), 'fu_pc1', 'line switches to YoY %');
  assert.equal(tog.length, 0, 'no pane asked for');
  const st = ctx.jhFredUnits.fcst();
  assert.ok(st.obs && st.obsOn && /^3M ahead \+7\.6% \u00b7 6M \u22124\.5% \u00b7 turn up ahead$/.test(st.text), st.text);
});

test('Copp sits beside YoY and %YoY for good (Dec 27), and on a phone with the icon rows folded the three stay on the ticker line', () => {
  const ui = read('jh-fred-ui.js');
  const calls = [];
  const ctx = page({ JHChartTransforms: { DEF: {}, change: (p, m) => 'engine:' + m }, jhSetMode: (m) => { calls.push(m); return true; }, jhGetView: () => ({ mode: calls[calls.length - 1] || 'price' }) });
  const bars = []; for (let i = 0; i < 900; i++) bars.push({ time: Date.UTC(2023, 0, 2) / 1000 + i * 86400, close: 100 + i });
  ctx.lastBars = bars;
  const legend = new El('div'); legend.id = 'legend'; DOC.body.appendChild(legend); DOC._ids.legend = legend;
  const sym = legend.appendChild(new El('div')); sym.className = 'leg-sym';
  vm.runInNewContext(ui, ctx);
  const pin = sym.querySelector('.jhfu-u').children.find((c) => c.classList && c.classList.contains('jhfu-pin'));
  assert.ok(pin, 'pinned trio on the ticker line');
  const pb = pin.children.filter((c) => c.attrs && c.attrs['data-q']);
  assert.deepEqual(pb.map((b) => b.textContent), ['\u0394YoY', '%YoY', 'Copp', 'Z', 'YoY Z']);   // Dec 28: Z and YoY Z after Copp
  assert.ok(/Tested since 1996/.test(pb[2].title) && /2011-2026/.test(pb[2].title) && /no edge/.test(pb[2].title), 'Copp carries its record and verdict');
  pb[2].dispatch('click'); assert.equal(calls.pop(), 'fu_cop');
  assert.match(ui, /\.jhfu-pin\{display:none!important/, 'hidden on wide screens (the ticker line shows them)');
  assert.match(ui, /@media\(max-width:620px\)\{\.jhfu-folded #legend \.jhfu-pin\{display:inline-flex!important\}\}/, 'shown on a phone while the rows are folded');
  assert.ok(!/\["unit", "cop", "Copp"/.test(ui), 'not a second time on the Turns line');
});

test('Z and YoY Z beside Copp (Dec 28): each point against its own history to date; prices against their own long-run trend', () => {
  const zlib = require('node:zlib');
  const pack = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(R, 'aws/ops/reports/8011-pattern-bars.json.gz'))));
  const b = pack.bars['^GSPC'], spx = b.t.map((t, i) => ({ time: t * 86400, value: b.c[i] })).filter((x) => x.value > 0);
  const day = (t) => new Date(t * 1000).toISOString().slice(0, 10);
  assert.equal(F.zModeOf(spx), 'trend');
  const z = F.compute(spx, { unit: 'zsc' }).points;
  assert.equal(day(z[0].time), '1975-01-02', 'from 5 years of history on');
  const last = z[z.length - 1]; assert.equal(day(last.time), '2026-12-15'); assert.ok(Math.abs(last.value - 0.596) < 0.001, String(last.value));   // the study (Python) read 0.60
  const early = F.compute(spx.slice(0, 8000), { unit: 'zsc' }).points;
  assert.equal(early[early.length - 1].value, z[early.length - 1].value, 'later bars never change an earlier reading');
  // a rate that does not grow is read as its level against its own average to date
  const rate = []; for (let i = 0; i < 2600; i++) rate.push({ time: Date.UTC(2015, 0, 1) / 1000 + i * 86400, value: 2 + Math.sin(i / 200) });
  assert.equal(F.zModeOf(rate), 'level');
  const rz = F.compute(rate, { unit: 'zsc' }).points, xs = rate.slice(0, rate.length).map((p) => p.value);
  const m = xs.reduce((a, c) => a + c, 0) / xs.length, sd = Math.sqrt(xs.reduce((a, c) => a + (c - m) * (c - m), 0) / (xs.length - 1));
  assert.ok(Math.abs(rz[rz.length - 1].value - (xs[xs.length - 1] - m) / sd) < 1e-9);
  const ui = read('jh-fred-ui.js');
  assert.match(ui, /\["zsc", "Z", "Z-score vs own history, to date/); assert.match(ui, /Verdict: a stretch gauge with a lean toward bounces, not a proven edge/);
  assert.ok(!/\["unit", "zsc", "Z"/.test(ui) && !/\["unit", "yzs", "YoY Z"/.test(ui), 'each shows once: not on the Frequency row or the Turns line');
});

test('Invert (Dec 28): Inv after Log and Alt+I flip the price chart; a lit badge says so; indicator windows stay upright; a new ticker resets', () => {
  const ui = read('jh-fred-ui.js'), eng = read('jh-chart-engine.js');
  const calls = []; let inv = false;
  const ctx = page({ JHChartTransforms: { DEF: {}, change: () => [] }, jhSetMode: () => true, jhGetView: () => ({ mode: 'price', scale: 0, tf: '1d', invert: inv }),
    jhSetInvert: (v) => { inv = v == null ? !inv : !!v; calls.push(inv); return inv; } });
  ctx.lastBars = Array.from({ length: 300 }, (_, i) => ({ time: Date.UTC(2023, 0, 2) / 1000 + i * 86400, close: 100 + i }));
  const legend = new El('div'); legend.id = 'legend'; DOC.body.appendChild(legend); DOC._ids.legend = legend;
  const sym = legend.appendChild(new El('div')); sym.className = 'leg-sym';
  vm.runInNewContext(ui, ctx);
  const pro = legend.children[1].children.find((c) => c.classList && c.classList.contains('jhfu-p'));
  const b = pro.children.find((c) => c.attrs && c.attrs['data-q'] === 'x:inv');
  assert.ok(b && /Alt\+I/.test(b.title) && /indicator windows and volume do not/.test(b.title));
  b.dispatch('click'); assert.deepEqual(calls, [true]);
  const badge = sym.querySelector('.jhfu-u').children.find((c) => c.attrs && c.attrs['data-inv']);
  assert.ok(badge && /Inverted/.test(badge.innerHTML || badge.textContent)); badge.dispatch('click'); assert.deepEqual(calls, [true, false], 'the badge turns it back');
  assert.match(ui, /html\.jh-inverted #legend \.jhfu-invb\{display:inline-flex!important;background:#ffb300/);
  assert.ok(eng.includes('window.jhSetInvert=function(v){') && eng.includes('e.key==="i"||e.key==="I"||e.code==="KeyI"'), 'Alt+I');
  assert.ok(eng.includes('if(oscCharts.indexOf(c)>=0) c.priceScale("right").applyOptions({invertScale:false});'), 'indicator windows stay upright');
  assert.ok(eng.includes('if(invert&&invSym&&invSym!==want){ invert=false; applyInvert(); } invSym=want;'), 'a new ticker opens the right way up');
  assert.ok(!eng.includes('if(lay.invert!=null) invert=lay.invert;'), 'a page load opens the right way up');
  assert.ok(eng.includes('if(invert&&invSym&&invSym!==s){ invert=false; applyInvert(); } invSym=s; }'), 'a ticker opened from search too');
  assert.match(ui, /html\.jh-inverted #chart::after\{content:'';position:absolute;inset:0;border:2px solid/, 'an amber frame round the inverted chart');
  assert.match(ui, /\.jhfu-folded #legend \.jhfu-pin\{position:absolute;left:0;top:calc\(100% \+ 4px\)/, 'folded phones: pinned icons on their own line');
  assert.ok(eng.includes('invertScale:') && !eng.includes('invertScaledValues'), 'the chart library option is invertScale');
});
