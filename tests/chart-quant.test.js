'use strict';
// Khalid, 2026-12-19 02:23 UTC: "Test and add all 8" (12-1 momentum, vol targeting, GARCH, market regimes, Hurst, carry,
// Kalman trend, CVaR). jh-chart-quant.js draws the panes on chart.html from the chart's own bars (regime and carry from
// the justhodl-quant-tools engine files); the engine's QUANT block lists them; jh-fred-ui.js puts a Quant icon line under
// the Turns icons. Records come from the engine's qt_records.py and must be the same dict.
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const zlib = require('zlib');
const { execFileSync } = require('child_process');

const ROOT = path.join(__dirname, '..');
const read = (f) => fs.readFileSync(path.join(ROOT, f), 'utf8');
const sha = (s) => crypto.createHash('sha256').update(s).digest('hex');
const QT = require('../jh-chart-quant.js');
const ledger = require('./helpers/chart-macro-line-preservation.cjs');

function bars(sym) {
  const B = JSON.parse(zlib.gunzipSync(fs.readFileSync(path.join(ROOT, 'aws/ops/reports/8011-pattern-bars.json.gz')))).bars[sym];
  return B.t.map((t, i) => ({ time: t * 86400, open: B.o[i], high: B.h[i], low: B.l[i], close: B.c[i], volume: B.v[i] }));
}
function fakeChart() {
  const made = [];
  const series = (kind, opts) => { const s = { kind, opts, data: null, lines: [], markers: null, setData(d) { this.data = d; }, createPriceLine(o) { this.lines.push(o); }, setMarkers(m) { this.markers = m; } }; made.push(s); return s; };
  return { made, c: { addLineSeries: (o) => series('line', o), addHistogramSeries: (o) => series('hist', o) } };
}
function head() { const ve = { textContent: '', title: '', style: {} }; return { ve, h: { title: '', querySelector: () => ve } }; }

test('the pane module carries the engine record word for word', () => {
  const py = execFileSync('python3', ['-c', 'import sys,json; sys.path.insert(0,"aws/lambdas/justhodl-quant-tools/source"); import qt_records as R; print(json.dumps(R.RECORD))'], { cwd: ROOT }).toString();
  assert.deepStrictEqual(QT.record, JSON.parse(py));
  assert.equal(QT.record.hurst.verdict, 'none');
});

test('JavaScript math gives the engine\'s numbers on the same bars', () => {
  const F = JSON.parse(read('tests/fixtures/chart-quant/math.json'));
  const M = QT.math, r = M.logReturns(F.c);
  const g = M.garchFilter(r, F.fit.omega, F.fit.alpha, F.fit.beta);
  assert.ok(Math.abs(g.ll - F.ll) < 1e-6 * Math.abs(F.ll), g.ll + ' vs ' + F.ll);
  assert.ok(Math.abs(g.h[g.h.length - 1] / F.h_last - 1) < 1e-9);
  const fit = M.garchFit(r);
  assert.ok(Math.abs(fit.alpha - F.fit.alpha) < 0.01 && Math.abs(fit.beta - F.fit.beta) < 0.01, JSON.stringify(fit));
  assert.ok(Math.abs(M.horizonVar(F.h_last, F.fit.omega, F.fit.alpha, F.fit.beta, 21) / F.hz - 1) < 1e-9);
  assert.ok(Math.abs(M.hurstVR(r.slice(-252)) - F.hurst) < 1e-9);
  const sd = (() => { const x = r.filter(Number.isFinite), m = x.reduce((a, b) => a + b, 0) / x.length; return Math.sqrt(x.reduce((a, b) => a + (b - m) ** 2, 0) / (x.length - 1)); })();
  const K = M.kalman(F.c.map(Math.log), sd * sd * 1e-4, 0.003 * 0.003 * sd * sd, sd * sd);
  assert.ok(Math.abs(K.lev[K.lev.length - 1] - F.klev_last) < 1e-9 && Math.abs(K.slo[K.slo.length - 1] - F.kslo_last) < 1e-12);
  const q = M.varCvar(r.slice(-500), 0.05);
  assert.ok(Math.abs(q[0] - F.var) < 1e-12 && Math.abs(q[1] - F.cvar) < 1e-12);
});

test('every per-symbol pane draws on S&P 500 bars with a readout and its tested record on hover', () => {
  const d = bars('SPY');
  const want = { xmom: /^12-1 momentum [+\u2212]\d/, xvt: /^Size \d\.\d\dx of normal/, xgarch: /^GARCH: next 21 days \d+% a year/, xhurst: /^Hurst 0\.\d\d/, xcvar: /^CVaR: worst 5% of bars average \u2212\d/ };
  for (const id of Object.keys(want)) {
    const f = fakeChart(), H = head();
    const pts = QT.draw({ c: f.c, d, o: { id }, head: H.h, out: [], sym: 'SPY' });
    assert.ok(pts && pts.length > 1000, id + ' points');
    assert.match(H.ve.textContent, want[id], id + ': ' + H.ve.textContent);
    assert.ok(/1996-2010|2011-2026/.test(H.ve.title) && /Verdict:/.test(H.ve.title), id + ' hover');
    assert.ok(!/NaN|undefined/.test(H.ve.textContent + H.ve.title), id);
    assert.ok(f.made.every((s) => !s.data || s.data.every((p) => Number.isFinite(p.value))), id + ' finite');
  }
});

test('size is the normal volatility over the forecast, capped at 2x, and CVaR sits beyond VaR', () => {
  const c = QT.calc(bars('SPY'));
  const n = c.size.length - 1;
  assert.ok(c.size[n] > 0 && c.size[n] <= 2);
  assert.ok(Math.abs(c.size[n] - Math.min(2, c.med / c.vol[n])) < 1e-12);
  assert.ok(c.cvar[n] > c.var[n] && c.var[n] > 0);
  assert.ok(c.fit.alpha > 0 && c.fit.beta > 0 && c.fit.alpha + c.fit.beta < 1);
});

test('the Kalman line follows the price and turns colour with its slope', () => {
  const d = bars('SPY'), line = QT.kalmanLine(d);
  assert.ok(line.length > d.length - 30);
  const last = line[line.length - 1], px = d[d.length - 1].close;
  assert.ok(Math.abs(last.value / px - 1) < 0.08, last.value + ' vs ' + px);
  assert.ok(new Set(line.map((p) => p.color)).size === 2);
});

test('intraday bars get a plain note, not a wrong number, when the daily bars cannot be read', () => {
  const d = bars('SPY').slice(-40), intr = [];
  for (const b of d) for (let h = 0; h < 7; h++) intr.push({ time: b.time + (14.5 + h) * 3600, close: b.close });
  const H = head();
  assert.equal(QT.draw({ c: fakeChart().c, d: intr, o: { id: 'xgarch' }, head: H.h, out: [] }), null);
  assert.match(H.ve.textContent, /^tested on daily bars, and the daily bars of this symbol could not be read/);   // no window.jhKlines here
});

test('regime and carry panes map the engine files onto the bars', () => {
  const d = bars('SPY').slice(-600);
  const days = d.map((b) => new Date(b.time * 1000).toISOString().slice(0, 10));
  QT._set('reg', { as_of: days[days.length - 1], states: ['calm', 'stressed', 'crisis'], d: days, p: days.map((x, i) => (i % 3 === 0 ? [80, 15, 5] : [10, 30, 60])), now: { state: 'crisis', p: [0.1, 0.3, 0.6], exposure: 0.45, days: 4 } });
  let f = fakeChart(), H = head();
  const rp = QT.draw({ c: f.c, d, o: { id: 'xreg' }, head: H.h, out: [] });
  assert.equal(rp.length, d.length);
  assert.match(H.ve.textContent, /^Market regime CRISIS \(4 days\)/);
  const hist = f.made.find((s) => s.kind === 'hist');
  assert.ok(hist.data.some((p) => p.color === '#ef5350') && hist.data.some((p) => p.color === '#26a69a'));
  const months = [...new Set(days.map((x) => x.slice(0, 7)))];
  QT._set('carry', { gap: { JPY: months.map((m) => [m, -3.5]) }, term: months.map((m) => [m, 0.7]), basket: months.map((m) => [m, 0.004]),
    now: [{ cur: 'BRL', side: 'long' }, { cur: 'JPY', side: 'short' }] });
  for (const [sym, re] of [['USDJPY', /JPY short rate 3\.50 pts below the dollar's \u00b7 holding this pair earns \+3\.50 pts/], ['TLT', /^Curve carry: 10-year minus 3-month bill \+0\.70/], ['AAPL', /^Currency carry basket \+\d+% since 1996 \u00b7 long BRL \u00b7 short JPY/]]) {
    f = fakeChart(); H = head();
    const cp = QT.draw({ c: f.c, d, o: { id: 'xcarry' }, head: H.h, out: [], sym });
    assert.ok(cp && cp.length === d.length, sym);
    assert.match(H.ve.textContent, re, sym + ': ' + H.ve.textContent);
  }
});

test('engine lists the QUANT block after CORE SIX with one pane branch and the Kalman overlay; chart.html loads the module first', () => {
  const eng = read('jh-chart-engine.js'), html = read('chart.html');
  for (const id of ['xmom', 'xvt', 'xgarch', 'xreg', 'xhurst', 'xcarry', 'xcvar']) assert.ok(eng.includes('{id:"' + id + '",n:"') && eng.includes(',cat:"Quant",k:"quant",'), id);
  assert.ok(eng.includes('{id:"kalm",n:"Kalman trend line",c:"#00e5ff",on:0,k:"kalm",cat:"Quant",w:2},'));
  assert.ok(eng.includes('else if(o.k==="quant"){') && eng.includes('if(ind.k==="kalm"){'));
  const six = eng.indexOf("<button type=button data-six-all"), lab = eng.indexOf('"<div class=lab>QUANT (HEDGE FUND TOOLS)</div>"'), ind = eng.indexOf('"<div class=lab>INDICATORS</div>"', six);
  assert.ok(six > 0 && six < lab && lab < ind);
  const tag = html.indexOf('<script src="/jh-chart-quant.js?v=20261219">'), engTag = html.indexOf('<script src="/jh-chart-engine.js?');
  assert.ok(tag > 0 && tag < engTag);
  assert.match(html, /&yoyf=20261218&qnt=20261219&repo=20261121&/);
});

test('the ledger takes this layer off first', () => {
  const L = require('./fixtures/chart-quant/pairs.json');
  for (const f of ['chart.html', 'jh-chart-engine.js']) {
    assert.equal(sha(ledger.peelQuant2(read(f), f)), L[f].after, f);   // Dec 19 second batch sits on top (below)
    assert.equal(sha(ledger.peelQuant(read(f), f)), L[f].before, f);
  }
});

// ---------------------------------------------------------------- second batch (jh-chart-quant.js 1.1.0)
// Khalid, 2026-12-19 04:49 UTC: "I loveeeee these mathematical formulas keep adding whatever ones that you think would
// improve my system". Volatility risk premium, correlation & crash link, CUSUM breaks, credit spread trend, drawdown & Ulcer,
// fragility. Records = qt_records.RECORD_MORE; maths = qt_more.py.
test('second batch: the pane module carries RECORD_MORE word for word, with plain verdicts', () => {
  const py = execFileSync('python3', ['-c', 'import sys,json; sys.path.insert(0,"aws/lambdas/justhodl-quant-tools/source"); import qt_records as R; print(json.dumps(R.RECORD_MORE))'], { cwd: ROOT }).toString();
  assert.deepStrictEqual(QT.record_more, JSON.parse(py));
  const v = Object.fromEntries(['vrp', 'corr', 'cusum', 'credit', 'pain', 'fragility'].map((k) => [k, QT.record_more[k].verdict]));
  assert.deepStrictEqual(v, { vrp: 'edge', corr: 'edge', cusum: 'risk', credit: 'risk', pain: 'none', fragility: 'none' });
  assert.deepStrictEqual(QT.ids_more, ['xvrp', 'xcorr', 'xcusum', 'xcred', 'xpain', 'xfrag', 'xmomy', 'xvoly', 'xspry']);   // xmomy: Dec 19 15:25, xvoly: 16:19, xspry: Dec 20 14:21
});

test('second batch: JavaScript maths gives qt_more.py numbers on the same closes', () => {
  const F = JSON.parse(read('tests/fixtures/chart-quant2/math.json')), M = QT.math;
  const u = M.ulcer(F.c, 252);
  assert.ok(Math.abs(u[u.length - 1] - F.ulcer_last) < 1e-12 && Math.abs(u[1500] - F.ulcer_mid) < 1e-12);
  const p = M.painStats(F.c, 252, 3);
  for (const k of Object.keys(F.pain)) assert.ok(Math.abs(p[k] - F.pain[k]) < 1e-9, k + ' ' + p[k] + ' vs ' + F.pain[k]);
  const lr = (v) => [NaN].concat(v.slice(1).map((b, i) => (v[i] && b ? Math.log(b / v[i]) : NaN)));
  const x = lr(F.c2), y = lr(F.c), cf = M.corrForecast(x, y);
  assert.ok(Math.abs(cf[cf.length - 1] - F.cf_last) < 1e-9 && Math.abs(cf[2000] - F.cf_mid) < 1e-9);
  const y1 = M.rollingCorr(x, y, 252); assert.ok(Math.abs(y1[y1.length - 1] - F.rc1y_last) < 1e-9);
  const lk = M.crashLink(x, y);
  for (const k of ['capture', 'tail', 'dbeta', 'beta']) assert.ok(Math.abs(lk[k] - F.link[k]) < 1e-9, k);
  const r = M.logReturns(F.c), h = M.garchFilter(r, F.fit.omega, F.fit.alpha, F.fit.beta).h;
  const K = M.cusumState(r.map((v, i) => (Number.isFinite(v) && h[i] > 0 ? v / Math.sqrt(h[i]) : NaN)));
  const n = K.state.length;
  assert.equal(K.state[n - 1], F.cusum_last[0]);
  assert.ok(Math.abs(K.up[n - 1] - F.cusum_last[1]) < 1e-6 && Math.abs(K.down[n - 1] - F.cusum_last[2]) < 1e-6);
  let flips = 0; for (let i = 1; i < n; i++) if (K.state[i] !== K.state[i - 1]) flips++;
  assert.equal(flips, F.cusum_states);
});

test('second batch: every pane draws with a readout and its record on hover; market panes read the engine file', () => {
  const d = bars('SPY'), days = d.map((b) => new Date(b.time * 1000).toISOString().slice(0, 10));
  const tail = days.slice(-1500);
  QT._set('mkt', { as_of: tail[tail.length - 1], d: tail, vix: tail.map((_, i) => 18 + (i % 9)), garch21: tail.map(() => 20), vrp: tail.map(() => 1),
    spread: tail.map(() => 1.8), spread_vs_1y: tail.map((_, i) => (i % 2 ? 0.1 : -0.1)), ar: tail.map(() => 0.6), ar_shift: tail.map((_, i) => (i % 50) / 20 - 1), turb_pct: tail.map((_, i) => i % 100),
    now: { vrp: { vix: 26, garch21: 20 }, credit: { spread: 1.9, vs_1y: 0.12, widening: true }, fragility: { ar: 0.6, ar_shift: 1.4, turb_pct: 85, markets: 41 } } });
  QT._set('spx', { as_of: days[days.length - 1], d: days, c: d.map((b) => b.close) });
  const want = { xvrp: /^Volatility risk premium \+6\.0 pts \u00b7 VIX 26\.00 vs GARCH 20\.00/, xcred: /^Credit spread 1\.90% \(CCC & lower high yield\) \u00b7 above its 1-year average by 0\.12 pts \u00b7 WIDENING/,
    xfrag: /^Fragility: absorption shift 1\.40 sd \(tightly coupled\)/, xcorr: /^Correlation with the S&P 500 next 3 months 1\.00 \u00b7 on the S&P's worst 5% of days it moved 1\.00x/,
    xcusum: /^CUSUM: last break (UP|DOWN) on \d{4}-\d\d-\d\d/, xpain: /^Drawdown [+\u2212]\d+\.\d% from the high of \d{4}-\d\d-\d\d \u00b7 Ulcer \d+\.\d%/ };
  for (const id of Object.keys(want)) {
    const f = fakeChart(), H = head();
    f.c.priceScale = () => ({ applyOptions() {} });
    const pts = QT.draw({ c: f.c, d, o: { id }, head: H.h, out: [], sym: 'SPY' });
    assert.ok(pts && pts.length > 1000, id + ' points ' + (pts && pts.length));
    assert.match(H.ve.textContent, want[id], id + ': ' + H.ve.textContent);
    assert.ok(/1996-2010|2011-2026/.test(H.ve.title) && /Verdict:/.test(H.ve.title), id + ' hover');
    assert.ok(!/NaN|undefined/.test(H.ve.textContent + H.ve.title), id);
    assert.ok(f.made.every((s) => !s.data || s.data.every((p) => Number.isFinite(p.value))), id + ' finite');
  }
  const H = head();
  assert.equal(QT.draw({ c: fakeChart().c, d: bars('SPY').filter((_, i) => i % 5 === 0), o: { id: 'xcorr' }, head: H.h, out: [], sym: 'SPY' }), null);
  assert.match(H.ve.textContent, /daily bars of SPY could not be read/);   // weekly bars: it reads the daily ones (none here)
});

test('second batch: the engine lists the six panes in Quant and the QUANT menu block, chart.html unchanged', () => {
  const eng = read('jh-chart-engine.js');
  for (const id of ['xvrp', 'xcorr', 'xcusum', 'xcred', 'xpain', 'xfrag']) {
    assert.ok(eng.includes('{id:"' + id + '",n:"'), id);
    assert.ok(eng.includes('row("' + id + '","'), id + ' menu row');
  }
  const cv = eng.indexOf('row("xcvar"'), ind = eng.indexOf('"<div class=lab>INDICATORS</div>"', cv);
  assert.ok(cv > 0 && eng.indexOf('row("xfrag"') > cv && eng.indexOf('row("xfrag"') < ind);
  const L = require('./fixtures/chart-quant2/pairs.json');
  assert.equal(sha(ledger.peelQuant3(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].after);   // Dec 19 picking models pane sits on top (below)
  assert.equal(sha(ledger.peelQuant2(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].before);
  assert.equal(L['chart.html'], undefined);
});

// ---------------------------------------------------------------- picking models pane (jh-chart-quant.js 1.2.0)
// Khalid, 2026-12-19 06:27 UTC: "Next batch is hedge funds and institutional investors tools to pick up stock and etfs and
// different asset classes". xpick draws an S&P 500 stock's ranks on the justhodl-pick-models engine's blends month by month
// since 1996 (/data/pick-models/s/<T>.json), with the blends' records from /data/pick-models.json on hover.
test('picking models pane: ranks since 1996 mapped to the bars, today\'s rank in the readout, records on hover', () => {
  const doc = JSON.parse(read('tests/fixtures/pick-models/doc.json'));
  QT._set('pm', doc);
  const rows = [];
  for (let y = 1996; y <= 2026; y++) for (let m = 1; m <= 12; m++) { if (y === 2026 && m > 11) break; const d = new Date(Date.UTC(y, m, 0)).toISOString().slice(0, 10); rows.push([d, (y * 7 + m) % 100, (y * 3 + m) % 100]); }
  QT._setPick('AAPL', { t: 'AAPL', as_of: '2026-12-18', month_end: '2026-11-30', now: { vmq: 88.4, def: 61.2, rank: 59, of: 503, traps: ['altman'] }, rows });
  const d = bars('AAPL');
  const f = fakeChart(), H = head();
  const pts = QT.draw({ c: f.c, d, o: { id: 'xpick' }, head: H.h, out: [], sym: 'NASDAQ:AAPL' });
  assert.ok(pts && pts.length > 1000);
  assert.match(H.ve.textContent, /^Picking models: value \+ momentum \+ quality 88\/100 \(rank 59 of 503\) \u00b7 defensive 61\/100 \u00b7 traps: Altman Z distress/);
  assert.ok(H.ve.title.includes('1996-2010') && H.ve.title.includes('2011-2026') && /Verdict:/.test(H.ve.title));
  assert.ok(!/NaN|undefined/.test(H.ve.textContent + H.ve.title));
  const lines = f.made.filter((s) => s.kind === 'line' && s.opts.title === 'V+M+Q');
  assert.equal(lines.length, 1);
  assert.equal(lines[0].data[lines[0].data.length - 1].value, 88.4);
  QT._setPick('SPY', null);
  const g = fakeChart(), H2 = head();
  assert.equal(QT.draw({ c: g.c, d, o: { id: 'xpick' }, head: H2.h, out: [], sym: 'SPY' }), null);
  assert.match(H2.ve.textContent, /^SPY is not ranked: the picking models rank S&P 500 members/);
  assert.equal(QT.pickSym('NYSE:BRK.B'), 'BRK-B');
});

test('picking models pane: the engine lists xpick in Quant and the QUANT menu, chart.html unchanged', () => {
  const eng = read('jh-chart-engine.js');
  assert.ok(eng.includes('{id:"xpick",n:"Picking models (S&P 500 ranks)",on:0,cat:"Quant",k:"quant",c:"#22c55e"},'));
  const fr = eng.indexOf('row("xfrag"'), pk = eng.indexOf('row("xpick"'), ind = eng.indexOf('"<div class=lab>INDICATORS</div>"', fr);
  assert.ok(fr > 0 && pk > fr && pk < ind);
  const L = require('./fixtures/chart-quant3/pairs.json');
  assert.equal(sha(ledger.peelQuant4(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].after);   // Dec 19 timing tools sit on top (below)
  assert.equal(sha(ledger.peelQuant3(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].before);
  assert.equal(L['chart.html'], undefined);
  assert.ok(QT.ids.includes('xpick'));
});

// ---------------------------------------------------------------- third batch: six timing tools (jh-chart-quant.js 1.3.0)
// Khalid, 2026-12-19 12:57 UTC: "Add more proven hedge funds and institutional investors tools that my system dont have. Start
// with the most popular ones". Calendar effects, VIX term structure, SKEW, risk appetite, CAPE valuation, Fed net liquidity.
test('timing tools: the pane module carries the engine record word for word', () => {
  const py = execFileSync('python3', ['-c', 'import sys,json; sys.path.insert(0,"aws/lambdas/justhodl-quant-tools/source"); import qt_records as R; print(json.dumps(R.RECORD_TIMING))'], { cwd: ROOT }).toString();
  assert.deepStrictEqual(QT.record_timing, JSON.parse(py));
  assert.deepStrictEqual(QT.ids_timing, ['xcal', 'xvts', 'xskew', 'xrai', 'xval', 'xliq']);
  assert.equal(QT.record_timing.liq.verdict, 'edge');
  assert.equal(QT.record_timing.vts.verdict, 'risk');
});

test('timing tools: each pane draws from the engine file with today\'s reading and its record on hover', (t) => {
  // the fixture is the engine's file of December 2026; a date in another year than today's is shown with its year, so read it on its own day
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-12-19T15:00:00Z') });
  QT._set('tim', JSON.parse(read('tests/fixtures/quant-timing/timing.json')));
  const want = {
    xvts: /^VIX term structure 0\.93 \(VIX 20\.38 \/ 3-month 22\.01\) \u00b7 contango/,
    xskew: /^SKEW 147\.39 \u00b7 95th percentile since 1990/,
    xrai: /^Risk appetite \u22120\.79 \u00b7 RISK-OFF \u00b7 weakest: Stocks vs Treasuries \u22121\.7/,
    xval: /^CAPE 38\.33 \(98th percentile since 1871\) \u00b7 excess CAPE yield 0\.96%/,
    xliq: /^Fed net liquidity \$5\.89T \u00b7 \+\$66bn in 4 weeks \u00b7 RISING/,
    xcal: /^Calendar: next turn of month Dec 31\u2013Jan 6, 2027, pre-holiday Dec 24, FOMC Jan 27, 2027 \u00b7 this chart since 2011: turn of month/,
  };
  const d = bars('SPY');
  for (const id of Object.keys(want)) {
    const f = fakeChart(), H = head();
    const pts = QT.draw({ c: f.c, d, o: { id }, head: H.h, out: [], sym: 'SPY' });
    assert.ok(pts && pts.length > 500, id + ' points ' + (pts && pts.length));
    assert.match(H.ve.textContent, want[id], id + ': ' + H.ve.textContent);
    assert.ok(/Verdict:/.test(H.ve.title) && /(1996-2010|2008-2015|2003-2012)/.test(H.ve.title), id + ' hover');
    assert.ok(!/NaN|undefined/.test(H.ve.textContent + H.ve.title), id);
    assert.ok(f.made.every((s) => !s.data || s.data.every((p) => Number.isFinite(p.value))), id + ' finite');
  }
  const H = head();
  assert.equal(QT.draw({ c: fakeChart().c, d: bars('SPY').filter((_, i) => i % 5 === 0), o: { id: 'xcal' }, head: H.h, out: [], sym: 'SPY' }), null);
  assert.match(H.ve.textContent, /daily bars of SPY could not be read/);
});

test('timing tools: calendar flags take the last trading day and the first 3, a weekday closure, FOMC days', () => {
  const day = (s) => Date.parse(s + 'T00:00:00Z') / 1000;
  const ts = ['2026-11-25', '2026-11-27', '2026-11-30', '2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04', '2026-12-09'].map(day);
  const F = QT.math.calFlags(ts, ['2026-12-09']);
  assert.deepStrictEqual(F.tom, [false, false, true, true, true, true, false, false]);
  assert.deepStrictEqual(F.pre, [true, false, false, false, false, false, true, false]);
  assert.deepStrictEqual(F.fomc, [false, false, false, false, false, false, false, true]);
});

test('timing tools: the engine lists the six panes in Quant and the QUANT menu, chart.html unchanged', () => {
  const eng = read('jh-chart-engine.js');
  for (const id of ['xcal', 'xvts', 'xskew', 'xrai', 'xval', 'xliq']) {
    assert.ok(eng.includes('{id:"' + id + '",n:"'), id);
    assert.ok(eng.includes('row("' + id + '","'), id + ' menu row');
  }
  const pk = eng.indexOf('row("xpick"'), lq = eng.indexOf('row("xliq"'), ind = eng.indexOf('"<div class=lab>INDICATORS</div>"', pk);
  assert.ok(pk > 0 && lq > pk && lq < ind);
  const L = require('./fixtures/chart-quant4/pairs.json');
  assert.equal(sha(ledger.peelQuant5(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].after);   // Dec 19 combined score sits on top (below)
  assert.equal(sha(ledger.peelQuant4(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].before);
  assert.equal(L['chart.html'], undefined);
});

test('timing tools: six more Quant icons after Picks, each with its tested record', () => {
  const src = read('jh-fred-ui.js');
  let last = src.indexOf('"xpick", "Picks"');
  assert.ok(last > 0);
  for (const [id, lab] of [['xcal', 'Cal'], ['xvts', 'VIXc'], ['xskew', 'SKEW'], ['xrai', 'RiskOn'], ['xval', 'CAPE'], ['xliq', 'Liq']]) {
    const i = src.indexOf('["ind", "' + id + '", "' + lab + '", "');
    assert.ok(i > last, id);
    last = i;
    const line = src.slice(i, src.indexOf('\n', i));
    assert.ok(/Tested/.test(line) && /(1996|2003|2008)/.test(line) && /Verdict:/.test(line), id);
  }
});

// ---------------------------------------------------------------- combined score (jh-chart-quant.js 1.4.0)
// Khalid, 2026-12-19 14:02 UTC, on a list of six: "Build all six". xscore = the justhodl-combined-score blend of the tested tools.
test('combined score pane: a market draws its monthly score with the read and the tested record on hover', () => {
  const H0 = JSON.parse(read('tests/fixtures/combined-score/history.json'));
  const D0 = JSON.parse(read('tests/fixtures/combined-score/doc.json'));
  QT._set('cs', H0);
  QT._set('csd', D0);
  const d = bars('SPY');
  const f = fakeChart(), H = head();
  const pts = QT.draw({ c: f.c, d, o: { id: 'xscore' }, head: H.h, out: [], sym: 'SPY' });
  assert.ok(pts && pts.length > 500, 'points ' + (pts && pts.length));
  assert.match(H.ve.textContent, /^Combined score \d+\/100 \u00b7 (BUY|SELL|hold)/);
  assert.ok(/2011-2026/.test(H.ve.title) && /Verdict:/.test(H.ve.title) && /combined-score\.html/.test(H.ve.title), H.ve.title);
  assert.ok(!/NaN|undefined/.test(H.ve.textContent + H.ve.title));
  assert.ok(f.made.every((s) => !s.data || s.data.every((p) => Number.isFinite(p.value))));
  assert.equal(QT.scoreId('^GSPC', H0), 'SPY');
  assert.equal(QT.scoreId('OANDA:EURUSD', H0), 'FX:EUR');
  assert.equal(QT.scoreId('AAPL', H0), null);
  assert.ok(QT.ids.includes('xscore'));
});

test('combined score pane: an S&P 500 stock shows the picking blend as its score; anything else says what is covered', () => {
  QT._set('cs', JSON.parse(read('tests/fixtures/combined-score/history.json')));
  QT._setPick('AAPL', { t: 'AAPL', as_of: '2026-12-16', now: { vmq: 84.5, def: 60 }, rows: [['1996-01-31', 40, 50], ['2026-11-30', 84.5, 60]] });
  const f = fakeChart(), H = head();
  const pts = QT.draw({ c: f.c, d: bars('SPY'), o: { id: 'xscore' }, head: H.h, out: [], sym: 'AAPL' });
  assert.ok(pts && pts.length > 100);
  assert.match(H.ve.textContent, /^Stock score 85\/100 \u00b7 BUY \(top fifth\)/);
  QT._setPick('ZZZZ', null);
  const H2 = head();
  assert.equal(QT.draw({ c: fakeChart().c, d: bars('SPY'), o: { id: 'xscore' }, head: H2.h, out: [], sym: 'ZZZZ' }), null);
  assert.match(H2.ve.textContent, /^no combined score for this symbol/);
});

test('combined score pane: the engine lists xscore in Quant and the QUANT menu after Fed net liquidity, chart.html unchanged', () => {
  const eng = read('jh-chart-engine.js');
  assert.ok(eng.includes('{id:"xscore",n:"Combined score (tested tools blended)",on:0,cat:"Quant",k:"quant",c:"#00e5ff"},'));
  const lq = eng.indexOf('row("xliq"'), sc = eng.indexOf('row("xscore"'), ind = eng.indexOf('"<div class=lab>INDICATORS</div>"', lq);
  assert.ok(lq > 0 && sc > lq && sc < ind);
  const L = require('./fixtures/chart-quant5/pairs.json');
  assert.equal(sha(ledger.peelPaneRoom(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].after);   // Dec 19 pane room fix sits on top (below)
  assert.equal(sha(ledger.peelQuant5(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].before);
  assert.equal(L['chart.html'], undefined);
});

test('combined score: a Score icon after Liq, with its tested record', () => {
  const src = read('jh-fred-ui.js');
  const lq = src.indexOf('["ind", "xliq", "Liq", "'), sc = src.indexOf('["ind", "xscore", "Score", "');
  assert.ok(lq > 0 && sc > lq);
  const line = src.slice(sc, src.indexOf('"]', sc));
  assert.ok(/1996-2010/.test(line) && /2011/.test(line) && /Verdict:/.test(line));
});

// ---------------------------------------------------------------- Dec 19 14:37-14:40: "cusum dont work" (pane room)
test('icons always show their window: a seventh window closes the oldest icon window, never draws nothing', () => {
  const eng = read('jh-chart-engine.js');
  const a = eng.indexOf('  var paneSeq=0;'), b = eng.indexOf('  function paneShow(id){');
  assert.ok(a > 0 && b > a);
  const vm = require('vm');
  const mk = (id, on) => ({ id, n: id, on });
  const OSC = [mk('rsi', 1), mk('macd', 1), mk('rsl', 1), mk('xmom', 0), mk('xvt', 0), mk('xgarch', 0), mk('xhurst', 0), mk('xcvar', 0), mk('xcusum', 0), mk('ext', 1)];
  OSC[9].externalPane = true;
  const toasts = [], ctx = { OSC, toast: (m) => toasts.push(m) };
  vm.runInNewContext(eng.slice(a, b) + ';this.paneRoomFor=paneRoomFor;', ctx);
  const press = (id) => { const o = OSC.find((x) => x.id === id); o.on = true; ctx.paneRoomFor(o); };
  ['xmom', 'xvt', 'xgarch'].forEach(press);                  // 6 windows: nothing closes
  assert.equal(toasts.length, 0);
  press('xhurst');                                           // 7th: the oldest icon window (Mom) closes
  assert.equal(OSC.find((x) => x.id === 'xmom').on, false);
  assert.match(toasts[0], /closed xmom to show xhurst/);
  press('xcvar'); press('xcusum');                           // VolT, then GARCH close; the chart's own RSI/MACD/RS stay
  const shown = OSC.filter((o) => o.on && o.externalPane !== true).slice(0, 6).map((o) => o.id);
  assert.deepEqual(shown, ['rsi', 'macd', 'rsl', 'xhurst', 'xcvar', 'xcusum']);
  assert.equal(OSC.find((x) => x.id === 'ext').on, true);    // a window outside the six is never touched
  const many = [mk('a', 1), mk('b', 1), mk('c', 1), mk('d', 1), mk('e', 1), mk('f', 1), mk('xcusum', 0)];
  const c2 = { OSC: many, toast: () => {} };
  vm.runInNewContext(eng.slice(a, b) + ';this.paneRoomFor=paneRoomFor;', c2);
  many[6].on = true; c2.paneRoomFor(many[6]);                // six of the chart's own: the first of them makes room
  assert.deepEqual(many.filter((o) => o.on).map((o) => o.id), ['b', 'c', 'd', 'e', 'f', 'xcusum']);
  assert.ok(eng.includes('if(it.on && !was && OSC.indexOf(it)>=0) paneShow(it.id);'));   // a redraw of a window already on takes no room or focus
});

// 1.4.1: an S&P 500 stock's score comes from its pick ranks, fetched on first draw; the pane must redraw when they land
// (ops 11804 saw AAPL's xscore stay on "loading" because only xpick was redrawn).
test('combined score pane redraws itself when a stock\'s pick ranks arrive', () => {
  const src = read('jh-chart-quant.js');
  const m = src.match(/function loadPick\(t\)\{[\s\S]*?\n  \}/);
  assert.ok(m, 'loadPick found');
  assert.equal((m[0].match(/redraw\("xscore"\)/g) || []).length, 2, 'ok and error paths both redraw xscore');
  assert.match(src, /var VERSION="1\.(4\.([1-9]|\d{2,})|([5-9]|\d{2,})\.\d+)";/);   // 1.4.1 or later
});

// ---------------------------------------------------------------- Dec 19 14:37: "In the credit spread trebd instead of baa use below CCC"
test('credit spread trend runs on the CCC & lower spread: record, hover, menu row and page say so, with the Baa version beside it', () => {
  const c = QT.record_more.credit;
  assert.equal(c.series, 'BAMLH0A3HYC');
  assert.match(c.what, /CCC & lower/);
  assert.equal(c.train_from, 1998);
  assert.ok(c.baa && c.baa.test.rule.sharpe === 0.77);
  const t = QT.tip('xcred');
  assert.match(t, /CCC & lower US high-yield spread/);
  assert.match(t, /1998-2010/);
  assert.match(t, /The Baa version it replaced/);
  assert.doesNotMatch(t, /Moody's Baa corporate bond yield minus/);
  const ui = read('jh-fred-ui.js');
  assert.match(ui, /"xcred", "Credit", "Credit spread trend: the ICE BofA CCC & lower high-yield spread/);
  const eng = read('jh-chart-engine.js');
  assert.ok(eng.includes('row("xcred","Credit spread trend (CCC & lower high yield)")'));
  const L = require('./fixtures/chart-ccc/pairs.json');
  assert.equal(sha(ledger.peelPaneFocus(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].after);   // pane focus layer sits on top (below)
  assert.equal(sha(ledger.peelCcc(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].before);
  const page = read('jh-quant-tools.js') + read('quant-tools.html');
  assert.ok(!/Baa corporate minus 10-year|Baa minus 10-year|Baa spread, change/.test(page));
  assert.match(page, /CCC &amp; lower high yield|CCC & lower high yield/);
  const bm = read('aws/lambdas/justhodl-quant-tools/source/qt_build_more.py');
  assert.match(bm, /CREDIT_SID = "BAMLH0A3HYC"/);
});

test('a window opened from an icon stays in view through redraws of panes that read their own file (ops 11203)', () => {
  const eng = read('jh-chart-engine.js');
  assert.ok(eng.includes('    try{ paneKeepInView(); }catch(eK){}'));
  assert.match(eng, /paneFocus=\{id:id, until:Date\.now\(\)\+6000\};/);
  const L = require('./fixtures/chart-pane-focus/pairs.json');
  assert.equal(sha(ledger.peelMomYoY(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].after);   // momentum change layer sits on top
  assert.equal(sha(ledger.peelPaneFocus(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].before);
});

test('on an hourly chart the per-symbol tools draw from the daily bars, each hour showing the last completed day (no look-ahead)', async () => {
  const daily = bars('SPY');
  const lastDay = daily[daily.length - 1].time;
  // three sessions of hourly bars after the daily history ends, plus the last daily session itself
  const hourly = [];
  for (let k = -1; k < 5; k++) for (let h = 14; h <= 20; h++) hourly.push({ time: lastDay + k * 86400 + h * 3600, close: 500 + k + h / 100 });
  let asked = null;
  global.window = { jhKlines: (s, tf) => { asked = [s, tf]; return Promise.resolve(daily); }, jhIndicatorOn: () => false, innerWidth: 1400 };
  try {
    for (const id of ['xmom', 'xgarch', 'xcvar', 'xcusum', 'xhurst', 'xvt', 'xpain', 'xcorr', 'xcal']) {
      delete QT._daily['SPYH'];
      const f = fakeChart(), H = head();
      assert.equal(QT.draw({ c: f.c, d: hourly, o: { id }, head: H.h, out: [], sym: 'SPYH' }), null, id + ' first draw waits');
      assert.match(H.ve.textContent, /^reading the daily bars of SPYH/);
      await new Promise((r) => setTimeout(r, 5));
      assert.deepEqual(asked, ['SPYH', '1d']);
      const f2 = fakeChart(), H2 = head();
      const pts = QT.draw({ c: f2.c, d: hourly, o: { id }, head: H2.h, out: [], sym: 'SPYH' });
      if (id === 'xcorr') continue;   // the correlation pane also needs the S&P 500 file (loaded elsewhere)
      assert.ok(pts && pts.length >= 21, id + ' points on the hourly bars: ' + (pts && pts.length) + ' ' + H2.ve.textContent);
      const hourTimes = new Set(hourly.map((b) => b.time));
      assert.ok(pts.every((p) => hourTimes.has(p.time)), id + ' every point sits on an hourly bar');
      const s = f2.made.find((x) => x.data && x.data.length);
      assert.ok(s.data.every((p) => hourTimes.has(p.time)), id + ' series moved onto the hourly bars');
      // a session's bars all carry the same reading: the last completed day before it
      const byDay = {};
      for (const p of s.data) { const dd = Math.floor(p.time / 86400); (byDay[dd] = byDay[dd] || new Set()).add(JSON.stringify(p.value)); }
      assert.ok(Object.values(byDay).every((v) => v.size === 1), id + ' one reading per session');
      if (id === 'xmom') {   // the session after the last daily bar shows that day's reading, not a later one
        const plain = QT.draw({ c: fakeChart().c, d: daily, o: { id }, head: head().h, out: [], sym: 'SPY' });
        const next = pts.filter((p) => Math.floor(p.time / 86400) === Math.floor(lastDay / 86400) + 1);
        assert.ok(next.length && next.every((p) => Math.abs(p.value - plain[plain.length - 1].value) < 1e-9), 'day after shows the last daily reading');
        const same = pts.filter((p) => Math.floor(p.time / 86400) === Math.floor(lastDay / 86400) - 1);
        assert.ok(same.length && same.every((p) => Math.abs(p.value - plain[plain.length - 3].value) < 1e-9 || Math.abs(p.value - plain[plain.length - 2].value) < 1e-9), 'a session shows the day before it');
      }
      assert.match(H2.ve.textContent, /from daily bars/, id);
    }
  } finally { delete global.window; }
});

// ---------------------------------------------------------------- Dec 19 15:25: "On 12-1 momwntum add change aver a year go and add it a new icon"
test('12-1 momentum change on a year: its own icon right after Mom, a pane with its tested record, the engine row', () => {
  const d = bars('SPY'), f = fakeChart(), H = head();
  const pts = QT.draw({ c: f.c, d, o: { id: 'xmomy' }, head: H.h, out: [], sym: 'SPY' });
  assert.ok(pts && pts.length > 1000, 'points');
  assert.match(H.ve.textContent, /^Momentum change on a year [+\u2212]\d+\.\d pts \(12-1 momentum [+\u2212]\d+\.\d% now vs [+\u2212]\d+\.\d% a year ago\) \u00b7 (GAINING|RECOVERING|LOSING|WEAKENING)/);
  assert.match(H.ve.title, /1996-2010/); assert.match(H.ve.title, /2011-2026/); assert.match(H.ve.title, /Verdict: cuts risk/);
  // the change equals today's 12-1 momentum minus the one 12 months back
  const c = QT.calc(d), mo = f.made.find((s) => s.opts && s.opts.title === '12-1 mom %').data, ch = f.made.find((s) => s.opts && s.opts.title === 'change on a year, pts').data;
  const last = ch[ch.length - 1], lm = mo[mo.length - 1];
  const yr = new Date(last.time * 1000); yr.setUTCMonth(yr.getUTCMonth() - 12);
  const back = mo.filter((p) => p.time <= yr.getTime() / 1000).pop();
  assert.ok(Math.abs(last.value - (lm.value - back.value)) < 1e-9, last.value + ' vs ' + (lm.value - back.value));
  assert.ok(c.mom && ch.every((p) => Number.isFinite(p.value)));
  assert.equal(QT.record_more.momyoy.verdict, 'risk');
  const ui = read('jh-fred-ui.js'), m1 = ui.indexOf('["ind", "xmom", "Mom"'), m2 = ui.indexOf('["ind", "xmomy", "MomYoY"'), m3 = ui.indexOf('["ind", "xvt", "VolT"');
  assert.ok(m1 > 0 && m2 > m1 && m3 > m2, 'MomYoY icon sits between Mom and VolT');
  const eng = read('jh-chart-engine.js');
  assert.ok(eng.includes('{id:"xmomy",n:"12-1 momentum, change on a year",on:0,cat:"Quant",k:"quant",c:"#26a69a"},'));
  assert.ok(eng.includes('row("xmomy","12-1 momentum, change on a year")+'));
  const L = require('./fixtures/chart-momyoy/pairs.json');
  assert.equal(sha(ledger.peelEarnGrowth(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].after);   // earnings growth layer sits on top
  assert.equal(sha(ledger.peelMomYoY(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].before);
});

// ---------------------------------------------------------------- Dec 19 16:19: "Do the same for volume Add another indicator for volume change over year"
test('volume change on a year: its own icon after MomYoY, a pane coloured by the price trend, its record, the engine row', () => {
  const d = bars('SPY'), f = fakeChart(), H = head();
  const pts = QT.draw({ c: f.c, d, o: { id: 'xvoly' }, head: H.h, out: [], sym: 'SPY' });
  assert.ok(pts && pts.length > 1000, 'points');
  assert.match(H.ve.textContent, /^Volume [+\u2212]\d+% vs a year ago \(last 21 days' average\) \u00b7 /);
  assert.match(H.ve.title, /1996-2010/); assert.match(H.ve.title, /Verdict: no tested edge/);
  const s = f.made.find((x) => x.opts && x.opts.title === 'volume vs a year ago %').data, n = d.length;
  const avg = (a, b) => { let t = 0; for (let j = a; j <= b; j++) t += d[j].volume; return t / (b - a + 1); };
  const want = (avg(n - 21, n - 1) / avg(n - 252 - 21, n - 252 - 1) - 1) * 100;
  assert.ok(Math.abs(s[s.length - 1].value - want) < 1e-9, s[s.length - 1].value + ' vs ' + want);
  const H2 = head();
  assert.equal(QT.draw({ c: fakeChart().c, d: d.map((b) => ({ time: b.time, close: b.close })), o: { id: 'xvoly' }, head: H2.h, out: [], sym: 'X' }), null);
  assert.match(H2.ve.textContent, /^no trading volume/);
  assert.equal(QT.record_more.volyoy.verdict, 'none');
  const ui = read('jh-fred-ui.js'), a = ui.indexOf('["ind", "xmomy", "MomYoY"'), b = ui.indexOf('["ind", "xvoly", "VolYoY"'), c = ui.indexOf('["ind", "xvt", "VolT"');
  assert.ok(a > 0 && b > a && c > b, 'VolYoY sits between MomYoY and VolT');
  const eng = read('jh-chart-engine.js');
  assert.ok(eng.includes('{id:"xvoly",n:"Volume, change on a year",on:0,cat:"Quant",k:"quant",c:"#26a69a"},'));
  const L = require('./fixtures/chart-volyoy/pairs.json');
  assert.equal(sha(ledger.peelRegimeVerdict(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].after);   // regime verdict layer (Dec 20) sits on top
  assert.equal(sha(ledger.peelVolYoY(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].before);
});

// ---------------------------------------------------------------- Dec 19 16:57: his Windows app photo, BTC-USD weekly: "no trading volume for this symbol"
test('volume change on a year reads volume from its first bar: weekly bars whose volume starts years after the prices (BTC-USD)', () => {
  const dly = bars('SPY'), wk = [];
  for (let i = 0; i + 5 <= dly.length; i += 5) {
    const g = dly.slice(i, i + 5);
    wk.push({ time: g[0].time, open: g[0].open, high: Math.max(...g.map((b) => b.high)), low: Math.min(...g.map((b) => b.low)), close: g[4].close, volume: g.reduce((a, b) => a + b.volume, 0) });
  }
  const cut = Math.floor(wk.length * 0.4), d = wk.map((b, i) => (i < cut ? { ...b, volume: 0 } : b));
  const f = fakeChart(), H = head();
  const pts = QT.draw({ c: f.c, d, o: { id: 'xvoly' }, head: H.h, out: [], sym: 'BTC-USD', tf: '1w' });
  assert.ok(pts && pts.length > 100, 'draws: ' + H.ve.textContent);
  assert.match(H.ve.textContent, /^Volume [+\u2212]\d+% vs a year ago \(last 4 weeks' average\)/);
  assert.ok(pts[0].time >= d[cut + 52].time, 'starts a year after the first volume');
  const n = d.length, avg = (a, b) => { let t = 0; for (let j = a; j <= b; j++) t += d[j].volume; return t / (b - a + 1); };
  assert.ok(Math.abs(pts[pts.length - 1].value - (avg(n - 4, n - 1) / avg(n - 56, n - 53) - 1) * 100) < 1e-9);
  // only a year of volume: says when it starts instead of "no trading volume"
  const H2 = head(), short = wk.map((b, i) => (i < wk.length - 40 ? { ...b, volume: 0 } : b));
  assert.equal(QT.draw({ c: fakeChart().c, d: short, o: { id: 'xvoly' }, head: H2.h, out: [], sym: 'X', tf: '1w' }), null);
  assert.match(H2.ve.textContent, /^needs two years of volume \(this symbol's volume starts \d{4}-\d\d-\d\d\)/);
  // daily bars with volume only in the last 60% still draw
  const H3 = head(), dd = dly.map((b, i) => (i < dly.length * 0.4 ? { ...b, volume: null } : b));
  assert.ok((QT.draw({ c: fakeChart().c, d: dd, o: { id: 'xvoly' }, head: H3.h, out: [], sym: 'X' }) || []).length > 1000, H3.ve.textContent);
});

// ---------------------------------------------------------------- Dec 20 14:21: "Add another indicator for price spread and in it add the option for percentage change from a year ago and add its icon to quant"
test('price spread: its own Quant icon after VolYoY, two views (the spread, its % change from a year ago), its record, the engine row', () => {
  const d = bars('SPY'), n = d.length;
  const rng = (k) => (d[k].high - d[k].low) / d[k - 1].close * 100;
  const avg = (a, b) => { let t = 0; for (let j = a; j <= b; j++) t += rng(j); return t / (b - a + 1); };
  QT.setSpreadMode('level');
  let f = fakeChart(), H = head();
  let pts = QT.draw({ c: f.c, d, o: { id: 'xspry' }, head: H.h, out: [], sym: 'SPY' });
  assert.ok(pts && pts.length > 1000);
  assert.ok(Math.abs(pts[pts.length - 1].value - avg(n - 21, n - 1)) < 1e-9, 'the 21-day average range');
  assert.match(H.ve.textContent, /^Price spread \d+\.\d\d% a day \(high to low, last 21 days average\) \u00b7 \d+\.\dx its 5-year median \u00b7 [+\u2212]\d+% vs a year ago/);
  QT.setSpreadMode('yoy'); assert.equal(QT.spreadMode(), 'yoy');
  f = fakeChart(); H = head();
  pts = QT.draw({ c: f.c, d, o: { id: 'xspry' }, head: H.h, out: [], sym: 'SPY' });
  const want = (avg(n - 21, n - 1) / avg(n - 252 - 21, n - 252 - 1) - 1) * 100;
  assert.ok(Math.abs(pts[pts.length - 1].value - want) < 1e-9, pts[pts.length - 1].value + ' vs ' + want);
  assert.match(H.ve.textContent, /^Price spread [+\u2212]\d+% vs a year ago \(/);
  assert.match(H.ve.title, /1996-2010/); assert.match(H.ve.title, /Verdict: cuts risk/);
  const hs = f.made.find((x) => x.opts && x.opts.title === 'spread vs a year ago %');
  assert.ok(hs.data.every((p) => p.color === (p.value >= 50 ? '#ef5350' : p.value >= 0 ? '#ffb300' : '#9598a1')));
  QT.setSpreadMode('level');
  const H2 = head();
  assert.equal(QT.draw({ c: fakeChart().c, d: d.map((b) => ({ time: b.time, close: b.close })), o: { id: 'xspry' }, head: H2.h, out: [], sym: 'X' }), null);
  assert.match(H2.ve.textContent, /^needs high and low prices/);
  assert.equal(QT.record_more.spryoy.verdict, 'risk');
  const ui = read('jh-fred-ui.js'), a = ui.indexOf('["ind", "xvoly", "VolYoY"'), b = ui.indexOf('["ind", "xspry", "Spread"'), c = ui.indexOf('["ind", "xvt", "VolT"');
  assert.ok(a > 0 && b > a && c > b, 'Spread sits between VolYoY and VolT');
  const eng = read('jh-chart-engine.js');
  assert.ok(eng.includes('{id:"xspry",n:"Price spread (and its change on a year)",on:0,cat:"Quant",k:"quant",c:"#7890c8"},'));
  const L = require('./fixtures/chart-spry/pairs.json'), W = require('./fixtures/chart-rsl-wait/pairs.json');
  assert.equal(sha(ledger.peelTrendBox(eng, 'jh-chart-engine.js')), W['jh-chart-engine.js'].after);   // Dec 21: the RS Line pane stops waiting for good (Dec 22 Trend box layer on top)
  assert.equal(sha(ledger.peelRslWait(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].after);
  assert.equal(sha(ledger.peelSpreadYoY(eng, 'jh-chart-engine.js')), L['jh-chart-engine.js'].before);
});

test('an eye beside Turns, Quant and Frequency shows or hides that row of icons, kept on this device', () => {
  const ui = read('jh-fred-ui.js');
  assert.match(ui, /tl\.appendChild\(eye\(tl, "t", "Turns", "jhfu-hid"\)\)/);
  assert.match(ui, /ql\.appendChild\(eye\(ql, "q", "Quant", "jhfu-hid"\)\)/);
  assert.match(ui, /row\.appendChild\(eye\(row, "f", "Frequency", "jhfu-hidf"\)\)/);
  assert.match(ui, /\.jhfu-t\.jhfu-hid>\.jhfu-b,/); assert.match(ui, /\.jhfu-f\.jhfu-hidf>\.jhfu-p/);
  assert.match(ui, /var ROWS_KEY = "jhfu_rows";/);
});
