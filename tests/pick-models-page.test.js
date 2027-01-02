'use strict';
// /pick-models.html (Khalid, 2026-12-19 06:27 UTC: "Next batch is hedge funds and institutional investors tools to pick up
// stock and etfs and different asset classes"): page module jh-pick-models.js over the engine's data/pick-models.json.
// Fixture = a real build of justhodl-pick-models on the study inputs (ops 11400), trimmed (tests/fixtures/pick-models/).
const test = require('node:test');
const assert = require('node:assert');
const fs = require('fs');
const path = require('path');
const P = require('../jh-pick-models.js');
const ROOT = path.join(__dirname, '..');
const doc = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests/fixtures/pick-models/doc.json'), 'utf8'));
const rec = JSON.parse(fs.readFileSync(path.join(ROOT, 'tests/fixtures/pick-models/record.json'), 'utf8'));

test('scorecard: benchmark first, then edge, cuts risk, none, every model with both periods', () => {
  const h = P.scorecard(doc);
  assert.ok(h.indexOf("class='bench'") < h.indexOf("data-id="));
  const e = h.indexOf('Tested edge'), r = h.indexOf('Cuts risk'), n = h.indexOf('No edge</td>');
  assert.ok(e > 0 && e < r && r < n, [e, r, n]);
  for (const m of doc.models) assert.ok(h.includes("data-id='" + m.id + "'"), m.id);
  // one bar with Proven tools: an edge needs a t of 2 or more after 2010, 1 to 2 is a weak edge
  const late = (m) => m.record.late.t, edges = doc.models.filter((m) => m.verdict === 'edge');
  assert.equal((h.match(/TESTED EDGE/g) || []).length, edges.filter((m) => late(m) >= 2).length);
  assert.equal((h.match(/WEAK EDGE/g) || []).length, edges.filter((m) => late(m) >= 1 && late(m) < 2).length);
  assert.ok(!/NaN|undefined/.test(h));
  const ord = P.modelOrder(doc.models);
  assert.equal(ord[0].verdict, 'edge');
  assert.equal(ord[ord.length - 1].verdict, 'none');
});

test('every record hover names both test periods and the worst fall', () => {
  for (const m of doc.models) {
    const t = P.recordTip(m);
    assert.ok(t.includes('1996-2010') && t.includes('2011-2026') && t.includes('Worst fall'), m.id);
    assert.ok(!/NaN|undefined/.test(t), m.id);
  }
});

test('stocks: S&P 500 row first, leaders first, any sort keeps the S&P 500 on top', () => {
  const h = P.stocksHtml(doc.stocks, doc.bench);
  const spx = h.indexOf("data-sym='SPY'"), first = h.indexOf("data-sym='" + doc.stocks[0].t + "'");
  assert.ok(spx > 0 && spx < first);
  const v = doc.stocks.map((r) => r.vmq);
  assert.deepStrictEqual(v, v.slice().sort((a, b) => b - a));
  const h2 = P.stocksHtml(doc.stocks, doc.bench, 'lowbeta', -1);
  assert.ok(h2.indexOf("data-sym='SPY'") < h2.indexOf("data-sym='", h2.indexOf("data-sym='SPY'") + 5));
  const s = P.sortWithBench([{ k: 'SPY', x: 1 }, { k: 'A', x: 3 }, { k: 'B', x: 5 }], (r) => r.x, -1, { k: 'k', v: 'SPY' });
  assert.deepStrictEqual(s.map((r) => r.k), ['SPY', 'B', 'A']);
  assert.ok(!/NaN|undefined/.test(h + h2));
});

test('ETF, country, commodity and bond tables each start with the S&P 500', () => {
  const t = P.tables(doc);
  for (const k of ['sector', 'country', 'commodity', 'bond']) {
    const h = t[k];
    const b = h.indexOf("class='bench'");
    assert.ok(b > 0 && b < h.indexOf('<tr', b + 10), k);
    assert.ok(h.includes('S&amp;P 500') && !/NaN|undefined/.test(h), k);
  }
  assert.match(P.gemHtml(doc.gem), /Dual momentum holds/);
});

test('today strip and status read the verdicts; change on a year from the growth curve', () => {
  const h = P.todayHtml(doc) + P.statusHtml(doc) + P.blendsHtml(doc);
  assert.match(h, /value \+ momentum \+ quality/i);
  assert.match(h, /with a tested edge/);
  assert.ok(!/NaN|undefined/.test(h));
  const c = rec.curves.vmq.curve;
  assert.ok(c[0][0] <= '1996-12-31');
  const g = P.yoyGap(c);
  assert.equal(g.length, c.length - 12);
  const a = c[12], b = c[0];
  assert.ok(Math.abs(g[0][1] - ((a[1] / b[1] - 1) - (a[2] / b[2] - 1))) < 1e-12);
  const y = P.yearGaps(rec.curves.vmq.years);
  assert.ok(y.length >= 30 && Math.abs(y[0][1] - (y[0][2] - y[0][3])) < 1e-12);
});

test('the page loads the module, names the engine and keeps its own order', () => {
  const html = fs.readFileSync(path.join(ROOT, 'pick-models.html'), 'utf8');
  assert.ok(html.includes('<meta name="jh-primary-engine" content="justhodl-pick-models">'));
  assert.ok(html.includes('<script src="/jh-pick-models.js?v=20261223"></script>'));
  assert.ok(html.includes('data-jh-own-order'));
  for (const id of ['pm-today', 'pm-score', 'pm-chart', 'pm-years', 'pm-stocks', 'pm-sector', 'pm-gem', 'pm-country', 'pm-commodity', 'pm-bond', 'pm-method', 'pm-risk', 'pm-leftout']) assert.ok(html.includes('id="' + id + '"'), id);
});

// hedge fund tools batch 4 (Khalid, 2026-12-22 00:41 UTC: "Do deep research and add any tools taht hedge funds and institutional
// investors use that arent in my system yet")
test('batch 4: new stock models scored, default-risk warning with its record, S&P 500 first, largest companies first', () => {
  for (const id of ['dd', 'lowvol', 'lowcorr', 'lowdbeta', 'lowivol', 'season', 'annprem', 'gpa', 'strev']) {
    const m = doc.models.find((x) => x.id === id);
    assert.ok(m && m.record.early && m.record.late && m.who, id);
  }
  const dr = doc.default_risk;
  assert.equal(dr.record.verdict, 'risk');
  assert.ok(dr.record.late.fall_share > 1.5 * dr.record.late.fall_share_all && dr.record.early.fall_share > 1.5 * dr.record.early.fall_share_all);
  const h = P.riskHtml(doc);
  const near = P.riskHtml(doc, 'dd'), dd = (s) => [...s.matchAll(/class='num neg'>(-?[\d.]+)</g)].map((x) => +x[1]);
  assert.ok(h.includes('always a fifth of the index') && near.includes('closest to default first'));
  assert.deepEqual(dd(near), dd(near).slice().sort((a, b) => a - b));
  assert.ok(h.indexOf("data-sym='SPY'") > 0 && h.indexOf("data-sym='SPY'") < h.indexOf("data-sym='" + dr.flagged[0][0] + "'"));
  const mv = dr.flagged.map((r) => r[5]).filter((x) => typeof x === 'number');
  assert.deepStrictEqual(mv, mv.slice().sort((a, b) => b - a));
  assert.ok(/2011-2026/.test(h) && /1996-2010/.test(h) && !/NaN|undefined/.test(h));
  assert.ok(!dr.flagged.some((r) => /Financial/.test(r[2] || '')), 'banks and insurers are left out of distance to default');
  const s = P.stocksHtml(doc.stocks, doc.bench);
  assert.ok(s.includes('Default safety') && s.includes('Earnings month'));
  assert.ok(doc.tested_left_out.length >= 5);
});

test('strict test column: after costs from 2011, a chip and the numbers (Dec 23 2026)', () => {
  const P = require('../jh-pick-models.js');
  const m = { id: 'x', verdict: 'edge', record: { strict: { verdict: 'weak', words: 'w', late: { net_ann: 0.138, base_ann: 0.122, t: 1.41 } } } };
  const c = P.strictCell(m); assert.match(c, /pm-st weak/); assert.match(c, /WEAK AFTER COSTS/); assert.match(c, /13\.8%/);
  const r = { id: 'y', verdict: 'risk', record: { strict: { verdict: 'fails', cuts_risk: true, late: { net_ann: 0.12, base_ann: 0.12, t: -0.2 } } } };
  assert.match(P.strictCell(r), /STILL CUTS RISK/);
  assert.match(P.strictCell({ record: {} }), /\u2014/);
});
