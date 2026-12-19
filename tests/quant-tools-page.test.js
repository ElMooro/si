'use strict';
// /quant-tools.html (Khalid, 2026-12-19: "Test and add all 8"): page module jh-quant-tools.js over the engine's
// data/quant-tools.json. Fixture = a real build of the engine on the study inputs (tests/fixtures/quant-tools/).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const P = require('../jh-quant-tools.js');
const ROOT = path.join(__dirname, '..');
const doc = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests/fixtures/quant-tools/doc.json'), 'utf8'));
const hist = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests/fixtures/quant-tools/history.json'), 'utf8'));

test('today strip leads with the regime and the S&P 500 reading', () => {
  const h = P.today(doc);
  assert.match(h, /Market regime/);
  assert.match(h, /S&P 500 position size/);
  assert.ok(!/NaN|undefined/.test(h));
});

test('scorecard lists all eight tools with plain verdicts, both periods', () => {
  const h = P.scorecard(doc);
  for (const n of ['12-1 momentum', 'Vol target size', 'GARCH volatility', 'Market regime (HMM)', 'Hurst exponent', 'Carry', 'Kalman trend', 'CVaR (expected shortfall)']) assert.ok(h.includes(n), n);
  assert.equal((h.match(/TESTED EDGE/g) || []).length, 3);
  assert.equal((h.match(/NO EDGE/g) || []).length, 1);
  assert.ok(h.includes('1996-2010') && h.includes('2011-2026') && !/NaN|undefined/.test(h));
});

test('the board keeps the S&P 500 first in every sort and groups by class', () => {
  const h = P.boardHtml(doc);
  const first = h.indexOf("data-id='SPY'"), qqq = h.indexOf("data-id='QQQ'");
  assert.ok(first > 0 && first < qqq);
  assert.ok(h.includes("class='grp'"));
  const rows = P.sortBoard(doc.board, (r) => (r.garch || {}).vol_21d, -1);
  assert.equal(rows[0].id, 'SPY');
  assert.ok(rows[1].garch.vol_21d >= rows[2].garch.vol_21d);
});

test('regime section shows the three states and the market table with the S&P 500 first', () => {
  const h = P.regimeHtml(doc);
  for (const s of ['CALM', 'STRESSED', 'CRISIS']) assert.ok(h.includes(s), s);
  const t = h.slice(h.indexOf('<table'));
  assert.ok(t.indexOf("class='bench'") > 0 && t.indexOf("class='bench'") < t.indexOf('</tr>', t.indexOf('<tbody>') + 10) + 10);
});

test('yearly returns compound monthly returns; change on a year looks back 12 months', () => {
  const y = P.yearly([['2020-01', 0.1], ['2020-02', 0.1], ['2021-01', -0.5]], 1);
  assert.deepStrictEqual(y.map((x) => x[0]), ['2020', '2021']);
  assert.ok(Math.abs(y[0][1] - 0.21) < 1e-12 && y[1][1] === -0.5);
  const pts = []; for (let i = 0; i < 120; i++) pts.push([Date.UTC(2010, 0, 1) + i * 7 * 86400000, i]);
  const ch = P.yoyChange(pts);
  assert.ok(ch.length > 50 && Math.abs(ch[ch.length - 1][1] - 52) <= 1);
  assert.ok(hist.momentum_portfolio.length && P.cumulative(hist.momentum_portfolio, 1).length === hist.momentum_portfolio.length);
});

test('carry and momentum sections name the basket legs and positions', () => {
  const c = P.carryHtml(doc), m = P.momHtml(doc);
  assert.match(c, /<b class='pos'>long<\/b>/);
  assert.match(c, /<b class='neg'>short<\/b>/);
  assert.match(m, /qt-chip pos/);
  assert.ok(!/NaN|undefined/.test(c + m));
});

test('the page loads the module, names the engine and keeps its own order', () => {
  const html = fs.readFileSync(path.join(ROOT, 'quant-tools.html'), 'utf8');
  assert.ok(html.includes('<meta name="jh-primary-engine" content="justhodl-quant-tools">'));
  assert.ok(html.includes('<script src="/jh-quant-tools.js?v=20261219c"></script>'));
  assert.ok(html.includes('data-jh-own-order'));
  for (const id of ['qt-today', 'qt-score', 'qt-board', 'qt-regime', 'qt-mom', 'qt-carry', 'qt-spx-vol', 'qt-spx-size', 'qt-spx-cvar', 'qt-spx-hurst']) assert.ok(html.includes('id="' + id + '"'), id);
});

// Second batch (Khalid, 2026-12-19 04:49 UTC: "I loveeeee these mathematical formulas keep adding whatever ones that you
// think would improve my system"): today tiles, scorecard, risk board with leaders by Martin ratio and the S&P 500 first.
test('second batch: today tiles read the market file and the S&P 500 row', () => {
  const h = P.moreToday(doc);
  for (const s of ['Volatility risk premium', 'Credit spread trend', 'S&P 500 trend break (CUSUM)', 'S&P 500 drawdown', 'Fragility']) assert.ok(h.includes(s), s);
  assert.ok(!/NaN|undefined/.test(h));
});

test('second batch: scorecard lists six tools with plain verdicts and the tool left out', () => {
  const h = P.moreScorecard(doc);
  for (const n of ['Volatility risk premium', 'Correlation &amp; crash link', 'Trend breaks (CUSUM)', 'Credit spread trend', 'Drawdown &amp; Ulcer', 'Fragility (absorption, turbulence)']) assert.ok(h.includes(n), n);
  assert.equal((h.match(/TESTED EDGE/g) || []).length, 2);
  assert.equal((h.match(/CUTS RISK/g) || []).length, 2);
  assert.equal((h.match(/NO EDGE/g) || []).length, 2);
  assert.match(h, /Tested and left out:<\/b> half-Kelly/);
  assert.ok(!/NaN|undefined/.test(h));
});

test('second batch: risk board pins the S&P 500 and puts the best Martin ratio next', () => {
  const h = P.riskBoardHtml(doc);
  const rows = [...h.matchAll(/data-id='([^']+)'/g)].map((m) => m[1]);
  assert.equal(rows[0], 'SPY');
  const martin = (id) => doc.board.find((r) => r.id === id).pain.martin;
  for (let i = 2; i < rows.length; i++) { const a = martin(rows[i - 1]), b = martin(rows[i]); if (Number.isFinite(a) && Number.isFinite(b)) assert.ok(a >= b, rows[i - 1] + ' ' + rows[i]); }
  assert.ok(h.includes('Crash link') && h.includes('CUSUM') && !/NaN|undefined/.test(h));
});

test('second batch: the page carries the three new sections, numbered after the first seven', () => {
  const html = fs.readFileSync(path.join(ROOT, 'quant-tools.html'), 'utf8');
  for (const [id, n] of [['s-more', 8], ['s-gauges', 9], ['s-rboard', 10], ['s-method', 13]]) assert.ok(html.includes('<section id="' + id + '" data-jh-sec="' + n + '">'), id);
  assert.ok(html.includes('data-qt-gm="yoy"') && html.includes('id="qt-g-vrp"') && html.includes('id="qt-rboard"'));
  assert.ok(hist.market && hist.market.d.length === hist.market.vix.length);
});

// Third batch (Khalid, 2026-12-19 12:57 UTC: "Add more proven hedge funds and institutional investors tools that my system dont
// have. Start with the most popular ones"): six timing tools, today tiles, scorecard, six gauges since 1996.
test('third batch: today tiles, scorecard with every verdict, and the two new sections before the method', () => {
  const { execFileSync } = require('child_process');
  const rec = JSON.parse(execFileSync('python3', ['-c', 'import sys,json; sys.path.insert(0,"aws/lambdas/justhodl-quant-tools/source"); import qt_records as R; print(json.dumps(R.RECORD_TIMING))'], { cwd: ROOT }).toString());
  const tim = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests/fixtures/quant-timing/timing.json'), 'utf8'));
  const d3 = Object.assign({}, doc, { timing_now: tim.now, record_timing: rec });
  const h = P.timingToday(d3);
  for (const s of ['Fed net liquidity', '$5.89T', 'VIX term structure', '0.93', 'Risk appetite', 'CAPE (Shiller)', '38.33', 'SKEW', 'Calendar', 'Dec 31']) assert.ok(h.includes(s), s);
  assert.ok(!/NaN|undefined/.test(h));
  const sc = P.timingScorecard(d3);
  assert.equal((sc.match(/TESTED EDGE/g) || []).length, 1);
  assert.equal((sc.match(/CUTS RISK/g) || []).length, 1);
  assert.equal((sc.match(/NO EDGE/g) || []).length, 4);
  assert.ok(sc.includes('2013-2026') && sc.includes('2016-2026') && sc.includes('put/call'));
  assert.ok(!/NaN|undefined/.test(sc));
  assert.match(P.timingToday({}), /not in this data yet/);
  const html = fs.readFileSync(path.join(ROOT, 'quant-tools.html'), 'utf8');
  for (const [id, n] of [['s-timing', 11], ['s-timing-hist', 12]]) assert.ok(html.includes('<section id="' + id + '" data-jh-sec="' + n + '">'), id);
  for (const id of ['qt-tim-today', 'qt-tim-score', 'qt-t-liq', 'qt-t-vts', 'qt-t-rai', 'qt-t-skew', 'qt-t-cape', 'qt-t-ecy']) assert.ok(html.includes('id="' + id + '"'), id);
  assert.ok(html.includes('data-qt-tm="yoy"'));
});
