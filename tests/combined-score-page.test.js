'use strict';
// /combined-score.html (Khalid, 2026-12-19 14:02 UTC, on a list of six: "Build all six"): page module jh-combined-score.js over
// engine justhodl-combined-score's documents. Fixtures = the engine's first live run (ops 11801), the history trimmed to four
// markets (tests/fixtures/combined-score/).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const P = require('../jh-combined-score.js');
const ROOT = path.join(__dirname, '..');
const J = (f) => JSON.parse(fs.readFileSync(path.join(ROOT, 'tests/fixtures/combined-score', f), 'utf8'));
const E = (x) => String(x).replace(/&/g, '&amp;').replace(/'/g, '&#39;').replace(/"/g, '&quot;');
const doc = J('doc.json'), trend = J('trend.json'), earn = J('earnings.json'), alerts = J('alerts.json'), hist = J('history.json');

test('board: S&P 500 first, then leaders (highest score) first, every market with its read', () => {
  const ord = P.boardOrder(doc.board);
  assert.equal(ord[0].id, 'SPY');
  const s = ord.slice(1).map((b) => b.score);
  assert.deepStrictEqual(s, s.slice().sort((a, b) => b - a));
  const h = P.boardHtml(doc);
  assert.ok(h.indexOf("data-sym='SPY'") < h.indexOf("data-sym='" + P.chartSym(ord[1].id) + "'"));
  for (const b of doc.board) assert.ok(h.includes(E(b.n)), b.id);
  assert.ok(!/NaN|undefined/.test(h));
  assert.equal(P.chartSym('FX:EUR'), 'EURUSD');
});

test('tools: weighted tools first, both test periods and the verdict on every row', () => {
  const h = P.toolsHtml(doc);
  for (const t of doc.tools) assert.ok(h.includes(E(t.n)), t.id);
  assert.ok(/TESTED EDGE/.test(h) && /FADED AFTER 2010/.test(h) && /NO EDGE/.test(h));
  assert.ok(!/NaN|undefined/.test(h));
});

test('record: both periods, buy / hold / sell, top third against all markets, timing rule', () => {
  const h = P.recordHtml(doc.record) + P.timingHtml(doc.record);
  assert.ok(h.includes('1996-2010') && h.includes('2011 onward'));
  assert.ok(h.includes('+11.9%') && h.includes('+6.4%'), 'buy and sell reads after 2010');
  assert.ok(!/NaN|undefined/.test(h));
  const g = P.yoyGap(doc.record.curve);
  assert.equal(g.length, doc.record.curve.length - 12);
  assert.ok(g.every((p) => Number.isFinite(p[1])));
  assert.equal(P.scoreYoY(hist.assets.SPY).length, hist.assets.SPY.length - 12);
});

test('today: S&P 500 tile, counts of buy / hold / sell, signals with an edge', () => {
  const h = P.todayHtml(doc, alerts);
  assert.ok(h.includes('S&amp;P 500 combined score') && /\d+ buy \u00b7 \d+ hold \u00b7 \d+ sell/.test(h));
  assert.ok(h.includes('Volatility risk premium rule'));
  assert.ok(!/NaN|undefined/.test(h + P.statusHtml(doc)));
});

test('stocks, trend replica, earnings drift, alerts and allocation render with their verdicts', () => {
  const s = P.stocksHtml(doc, doc.stocks.top);
  assert.ok(s.indexOf("data-sym='SPY'") < s.indexOf("data-sym='" + doc.stocks.top[0].t + "'"));
  const t = P.trendHtml(trend);
  assert.ok(t.includes('Financial crisis') && t.includes('Trend-fund replica') && /CUTS RISK/.test(t));
  const e = P.earningsHtml(earn);
  assert.ok(e.includes('2011 onward, SUE') && /NO EDGE/.test(e));
  const a = P.alertsHtml(alerts);
  assert.ok(a.includes('CUSUM trend break') && a.includes('notice address'));
  const pb = { backtest: { methods: [{ id: 'spx', n: 'S&P 500', stats: { first_half: { cagr: 0.06 }, second_half: { cagr: 0.13, max_dd: -0.24 } } },
    { id: 'erc', n: 'Risk parity', stats: { first_half: { cagr: 0.07 }, second_half: { cagr: 0.06 } } }] } };
  const al = P.allocHtml(pb);
  assert.ok(al.indexOf('S&amp;P 500') < al.indexOf('Risk parity'));
  for (const x of [s, t, e, a, al]) assert.ok(!/NaN|undefined/.test(x));
});

test('page wiring: the HTML loads the module and every section it fills', () => {
  const html = fs.readFileSync(path.join(ROOT, 'combined-score.html'), 'utf8');
  assert.ok(html.includes('src="/jh-combined-score.js'));
  for (const id of ['cs-status', 'cs-today', 'cs-board', 'cs-record', 'cs-curve', 'cs-years', 'cs-hist', 'cs-sym', 'cs-tools', 'cs-stocks', 'cs-all', 'cs-trend', 'cs-earn', 'cs-alloc', 'cs-alerts'])
    assert.ok(html.includes('id="' + id + '"'), id);
  assert.ok(html.includes('justhodl-combined-score'));
});
test("the board sorts by its headings and keeps the S&P 500 on top", () => {
  const src = require("fs").readFileSync(require("path").join(__dirname, "..", "jh-combined-score.js"), "utf8"), html = require("fs").readFileSync(require("path").join(__dirname, "..", "combined-score.html"), "utf8");
  assert.match(src, /closest\("\.pm-board th"\);\s*if \(th\) \{ sortBoard\(th\); return; \}/);
  assert.match(html, /\.pm-board tr\[data-sym\]\{cursor:pointer\}/);
  const fn = src.slice(src.indexOf("function sortBoard"), src.indexOf("function chartSym")), row = (n, s, b) => ({ n, cells: ["", n, "", s].map(t => ({ textContent: t })), classList: { contains: c => c === "bench" && b } });
  const rows = [row("Gold", "7.9"), row("S&P 500", "26.3", true), row("Dollar", "77.9"), row("None", "—"), row("Loss", "−5")], body = { rows, out: [], appendChild(r) { this.out.push(r.n); } }, a = {};
  const ths = [0, 1, 2, 3].map(() => ({ removeAttribute() {}, setAttribute(k, v) { a[k] = v; }, getAttribute: k => a[k] || null, classList: { contains: c => c === "num" } }));
  const th = ths[3]; th.parentNode = { children: ths }; th.closest = () => ({ tBodies: [body] });
  const sort = new Function(fn + "; return sortBoard;")();
  sort(th); assert.deepEqual(body.out, ["S&P 500", "Dollar", "Gold", "Loss", "None"]); body.out = []; sort(th); assert.deepEqual(body.out, ["S&P 500", "Loss", "Gold", "Dollar", "None"]);
});
