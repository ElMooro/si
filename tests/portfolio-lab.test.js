'use strict';
// jh-portfolio-lab.js: the portfolio optimizer and risk lab. Synthetic prices with known answers.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const L = require('../jh-portfolio-lab.js');

function rng(seed) { let s = seed >>> 0; return () => { s = (s * 1664525 + 1013904223) >>> 0; return s / 4294967296; }; }
function gauss(r) { const u = Math.max(1e-12, r()), v = r(); return Math.sqrt(-2 * Math.log(u)) * Math.cos(2 * Math.PI * v); }
// Daily closes from a start date, weekdays only, as {d, c}.
function walk(start, n, drift, vol, seed, shared, rho) {
  const r = rng(seed), out = []; let c = 100, t = Date.parse(start + 'T00:00:00Z') / 1000;
  for (let i = 0; i < n; i++) {
    const dt = new Date(t * 1000).getUTCDay();
    if (dt === 0 || dt === 6) { t += 86400; i--; continue; }
    const z = shared ? rho * shared[out.length % shared.length] + Math.sqrt(1 - rho * rho) * gauss(r) : gauss(r);
    c *= 1 + drift + vol * z;
    out.push({ d: new Date(t * 1000).toISOString().slice(0, 10), c });
    t += 86400;
  }
  return out;
}
const market = (() => { const r = rng(7); return Array.from({ length: 9000 }, () => gauss(r)); })();
function universe() {
  return {
    SPY: walk('1995-01-02', 8000, 0.0004, 0.011, 1, market, 1),
    AAA: walk('1995-01-02', 8000, 0.0003, 0.012, 2, market, 0.6),
    BND: walk('2002-07-01', 6000, 0.0001, 0.004, 3, market, -0.3),
    GLD: walk('2004-11-18', 5500, 0.0002, 0.010, 4, null, 0)
  };
}

test('closes are cleaned, deduplicated by day and aligned on shared days from the youngest start', () => {
  const b = L.cleanBars([{ time: 1700000000, close: 10 }, { time: 1700000000 + 3600, close: 11 }, { time: 1700086400, close: -1 }, { time: 1700172800, close: 12, adjclose: 6 }]);
  assert.equal(b.length, 2);
  assert.equal(b[0].c, 11, 'later bar of the same day wins');
  assert.equal(b[1].c, 6, 'adjusted close is used when the bar has one');
  const U = universe(), al = L.align(U, ['SPY', 'GLD']);
  assert.equal(al.start, U.GLD[0].d);
  assert.equal(al.px.SPY.length, al.days.length);
});

test('statistics match hand calculations', () => {
  const r = [0.01, -0.02, 0.03, -0.01, 0.0];
  const s = L.stats(r, 0);
  const g = r.reduce((a, x) => a * (1 + x), 1);
  assert.ok(Math.abs(s.total - (g - 1)) < 1e-12);
  const m = 0.002, sd = Math.sqrt(r.reduce((a, x) => a + (x - m) ** 2, 0) / 4);
  assert.ok(Math.abs(s.vol - sd * Math.sqrt(252)) < 1e-12);
  assert.ok(Math.abs(s.mdd - (-0.02)) < 1e-12, 'deepest fall: the 2% day from the first top beats the later 1% dip');
  assert.ok(Math.abs(s.var99 - 0.0196) < 1e-9, 'historical quantile with interpolation');
  const beta = L.stats(r.map(x => 2 * x), 0, r);
  assert.ok(Math.abs(beta.beta - 2) < 1e-12 && Math.abs(beta.corrSpx - 1) < 1e-12);
});

test('simplex projection keeps weights long only, adding to one, under the cap', () => {
  for (const [v, cap] of [[[0.9, 0.5, -0.2, 0.1], 1], [[3, 1, 1, 1], 0.4], [[0, 0, 0, 0], 0.25], [[5, -5], 0.3]]) {
    const w = L.project(v, cap), c = Math.max(cap, 1 / v.length);
    assert.ok(Math.abs(w.reduce((a, b) => a + b, 0) - 1) < 1e-9);
    assert.ok(w.every(x => x >= -1e-12 && x <= c + 1e-9), JSON.stringify([v, cap, w]));
  }
});

test('two uncorrelated assets: lowest risk matches the closed form, equal risk splits by inverse volatility', () => {
  const C = [[0.04, 0], [0, 0.01]], mu = [0.08, 0.04];
  const o = L.optimise(mu, C, 0, 1);
  assert.ok(Math.abs(o.minVar.w[0] - 0.2) < 1e-4, 'w1 = s2² / (s1² + s2²)');
  assert.ok(Math.abs(o.riskParity.w[0] - 1 / 3) < 1e-6, 'w ∝ 1/σ');
  const rc = L.riskContrib(C, o.riskParity.w);
  assert.ok(Math.abs(rc[0] - 0.5) < 1e-6);
  // Tangency for uncorrelated assets: w ∝ μ/σ² = (2, 4) → (1/3, 2/3)
  assert.ok(Math.abs(o.maxSharpe.w[0] - 1 / 3) < 2e-3, 'best return for risk ' + o.maxSharpe.w[0]);
  for (let i = 1; i < o.frontier.length; i++) assert.ok(o.frontier[i].ret > o.frontier[i - 1].ret && o.frontier[i].vol >= o.frontier[i - 1].vol - 1e-9);
  assert.ok(o.frontier.every(p => p.sharpe <= o.maxSharpe.sharpe + 1e-6));
  const capped = L.optimise(mu, C, 0, 0.6);
  assert.ok(capped.maxSharpe.w.every(x => x <= 0.6 + 1e-9));
});

test('slumps are found from the benchmark closes and replayed with held weights', () => {
  const days = ['1996-01-02', '1996-02-01', '1996-03-01', '1996-04-01', '1996-05-01', '1996-06-03', '1996-07-01'];
  const spy = [100, 110, 90, 80, 95, 111, 105].map((c, i) => ({ d: days[i], c }));
  const s = L.slumps(spy, 0.15);
  assert.equal(s.length, 1);
  assert.equal(s[0].peak, '1996-02-01');
  assert.equal(s[0].low, '1996-04-01');
  assert.ok(Math.abs(s[0].drop - (80 / 110 - 1)) < 1e-12);
  assert.equal(s[0].recovered, '1996-06-03');
  const bnd = [50, 50, 51, 52, 52, 52, 52].map((c, i) => ({ d: days[i], c }));
  const r = L.replay(s, { SPY: spy, BND: bnd }, ['SPY', 'BND'], [0.6, 0.4]);
  assert.ok(Math.abs(r[0].port - (0.6 * (80 / 110 - 1) + 0.4 * (52 / 50 - 1))) < 1e-12);
  assert.equal(r[0].worst.sym, 'SPY');
  const young = L.replay(s, { SPY: spy, NEW: bnd.slice(3) }, ['SPY', 'NEW'], [0.5, 0.5]);
  assert.equal(young[0].port, null);
  assert.deepEqual(young[0].missing, ['NEW']);
});

test('a fall of the same size on the way back to a record counts too, marked as inside the bigger one', () => {
  const px = [100, 50, 80, 64, 90, 101, 99];
  const spy = px.map((c, i) => ({ d: '20' + String(10 + i) + '-01-04', c }));
  const s = L.slumps(spy, 0.15, '2000-01-01');
  assert.deepEqual(s.map(x => [x.peak.slice(0, 4), Math.round(x.drop * 100), x.inside ? x.inside.slice(0, 4) : null]), [['2010', -50, null], ['2012', -20, '2010']]);
  assert.equal(s[0].recovered, '2015-01-04');
  assert.ok(L.html.stress({ stress: L.replay(s, { SPY: spy }, ['SPY'], [1]) }).includes('on the way back from 2010-01'));
});

test('calendar years use year-end closes and leave out years a holding did not trade', () => {
  const s = { SPY: [{ d: '1995-12-29', c: 100 }, { d: '1996-12-31', c: 120 }, { d: '1997-12-31', c: 108 }], NEW: [{ d: '1996-12-31', c: 10 }, { d: '1997-12-31', c: 12 }] };
  const y = L.calendarYears(s, ['SPY', 'NEW'], [0.5, 0.5], 'SPY', 1996);
  assert.deepEqual(y.map(x => x.year), [1997, 1996]);
  assert.ok(Math.abs(y[0].spx - (-0.1)) < 1e-12);
  assert.ok(Math.abs(y[0].port - (0.5 * -0.1 + 0.5 * 0.2)) < 1e-12);
  assert.equal(y[1].port, null);
  assert.deepEqual(y[1].missing, ['NEW']);
});

test('holdings text: weights scaled to 100%, blanks share what is left, dots become dashes', () => {
  const h = L.parseHoldings('SPY 60, ief 20; brk.b\nGLD');
  assert.deepEqual(h.map(x => x.sym), ['SPY', 'IEF', 'BRK-B', 'GLD']);
  assert.ok(Math.abs(h[0].w - 0.6) < 1e-12 && Math.abs(h[2].w - 0.1) < 1e-12);
  const e = L.parseHoldings('AAPL, MSFT, NVDA, AMZN');
  assert.ok(e.every(x => Math.abs(x.w - 0.25) < 1e-12));
  const big = L.parseHoldings('SPY 3, TLT 1');
  assert.ok(Math.abs(big[0].w - 0.75) < 1e-12);
});

test('a full run on synthetic history: shared window, risk shares add to one, years and slumps since 1996', () => {
  const U = universe(), H = L.parseHoldings('SPY 50, AAA 20, BND 20, GLD 10');
  const A = L.analyse(U, H, { rf: 0.02, cap: 1 });
  assert.ok(!A.error, A.error);
  assert.equal(A.window.start, U.GLD[0].d, 'youngest holding sets the shared window');
  assert.ok(Math.abs(A.risk.reduce((a, b) => a + b, 0) - 1) < 1e-9);
  assert.ok(A.namedStats.minVar.vol <= A.namedStats.current.vol + 1e-9, 'lowest-risk mix is not riskier than the typed weights');
  assert.ok(A.named.maxSharpe.sharpe >= A.named.current.sharpe - 1e-6);
  assert.ok(A.port.beta > 0.3 && A.port.beta < 1.2);
  assert.ok(A.years.length >= 20 && A.years[A.years.length - 1].year === 1996);
  assert.ok(A.years.filter(y => y.port != null).length < A.years.length, 'early years without bonds and gold are left blank');
  assert.ok(A.stress.every(s => s.drop <= -0.15 && s.peak >= '1996-01-01'));
  const t = L.trimWindow(L.align(U, ['SPY', 'AAA']), 5);
  assert.ok(t.days.length > 1200 && t.days.length < 1320);
  assert.match(L.analyse(U, L.parseHoldings('SPY, ZZZ'), {}).error, /no price history for ZZZ/);
  const html = [L.html.tiles(A), L.html.holdings(A), L.html.risk(A), L.html.corr(A.corr, A.syms), L.html.frontier(A), L.html.weights(A), L.html.years(A).html, L.html.yearBars(A), L.html.stress(A)].join('');
  assert.ok(!/NaN|undefined|Infinity/.test(html), 'no broken values');
  const body = L.html.holdings(A).split('<tbody>')[1]; assert.ok(body.indexOf('S&P 500 (SPY)') >= 0 && body.indexOf('S&P 500 (SPY)') < body.indexOf('Your portfolio') && body.indexOf('Your portfolio') < body.indexOf('AAA'), 'S&P 500 row comes first, then the portfolio');
});

test('the page loads the lab and is registered in GO, the desktop menu and the leaders rule', () => {
  const root = path.join(__dirname, '..');
  const page = fs.readFileSync(path.join(root, 'portfolio-lab.html'), 'utf8');
  assert.ok(page.includes('/jh-portfolio-lab.js?v=') && page.includes('JHPortfolioLab.mount(window)') && page.includes('data-jh-own-order="1"'));
  for (const id of ['pl-input', 'pl-tiles', 'pl-hold', 'pl-growth', 'pl-dd', 'pl-riskbars', 'pl-front', 'pl-weights', 'pl-corr', 'pl-stress', 'pl-yearbars', 'pl-years-t', 'ps-sources']) assert.ok(page.includes('id="' + id + '"'), id);
  const go = fs.readFileSync(path.join(root, 'jh-chart-bbgo.js'), 'utf8');
  assert.ok(/id: "POPT"[^\n]*href: "\/portfolio-lab.html"/.test(go));
  const reg = fs.readFileSync(path.join(root, 'desktop/registry.json'), 'utf8');
  assert.ok(reg.includes('"page:/portfolio-lab.html|'));
});
