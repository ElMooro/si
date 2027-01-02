// The buy checklist reads a symbol's own rules in the browser (jh-buy-check.js on the chart's jh-chart-dock-tech.js math); the
// screener reads every stock with the engine's Python port (aws/lambdas/justhodl-buy-check/source/bc_rules.py + bc_tech.py).
// This suite runs both over the same real banked bars, cut at many days, and requires the same answers and numbers, so a rule
// changed on one side and not the other fails here.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const { spawnSync } = require('node:child_process');

const root = path.join(__dirname, '..');
const bars = JSON.parse(fs.readFileSync(path.join(root, 'tests/fixtures/campaign-scan-bars.json'), 'utf8')).bars;
const CUTS = [0, 40, 90, 150, 230, 320, 410];

const toBars = (rows) => rows.map((r) => ({ time: Math.floor(r[0] / 1000), open: r[1], high: r[2], low: r[3], close: r[4], volume: r[5] }));
function cases() {
  const out = [];
  // the S&P 500 stand-in for the "held in the dump, recovered higher" rule: QQQ (the fixture has no SPY)
  const spx = toBars(bars.SPY || Object.values(bars)[0]);
  for (const [t, rows] of Object.entries(bars)) {
    const d = toBars(rows);
    for (const c of CUTS) out.push({ id: `${t}@${c}`, d: c ? d.slice(0, d.length - c) : d, spx });
  }
  return out;
}

function browser(all) {
  const ctx = { console, setTimeout };
  ctx.window = ctx;
  vm.runInNewContext(fs.readFileSync(path.join(root, 'jh-chart-dock-tech.js'), 'utf8'), ctx);
  vm.runInNewContext(fs.readFileSync(path.join(root, 'jh-buy-check.js'), 'utf8'), ctx);
  const out = {};
  for (const c of all) out[c.id] = JSON.parse(JSON.stringify(ctx.JHBuyCheck.assetRules(c.d, { spx: c.spx }, ctx.JHDockTech)));
  return out;
}

const PY = `
import json, sys
sys.path.insert(0, sys.argv[1])
import bc_rules as R
cases = json.load(sys.stdin)
json.dump({c["id"]: R.asset_rules(c["d"], {"spx": c["spx"]}) for c in cases}, sys.stdout, default=str)
`;

function python(all) {
  const r = spawnSync('python3', ['-c', PY, path.join(root, 'aws/lambdas/justhodl-buy-check/source')], { input: JSON.stringify(all), maxBuffer: 1 << 28 });
  assert.equal(r.status, 0, String(r.stderr));
  return JSON.parse(String(r.stdout));
}

function near(a, b, what) {
  if (a == null || b == null) { assert.equal(a == null, b == null, `${what}: ${a} vs ${b}`); return; }
  if (typeof a === 'number') { assert.ok(Math.abs(a - b) <= 1e-6 * Math.max(1, Math.abs(a)), `${what}: ${a} vs ${b}`); return; }
  assert.deepEqual(a, b, what);
}

test('browser checklist and engine screener give the same answers on real bars', () => {
  const all = cases();
  const js = browser(all), py = python(all);
  let compared = 0, passes = 0;
  for (const c of all) {
    const a = js[c.id], b = py[c.id];
    assert.equal(a.length, b.length, c.id);
    for (let i = 0; i < a.length; i++) {
      const x = a[i], y = b[i], w = `${c.id} ${x.id}`;
      assert.equal(x.id, y.id, w);
      assert.equal(x.ok, y.ok, `${w}: ${x.why} | ${y.why}`);
      if (x.ok) passes++;
      compared++;
      if (x.id === 'own') assert.deepEqual(x.data.frames, y.data.frames, w);
      if (x.id === 'base') for (const k of ['money_score', 'ma250', 'ma200', 'ma50', 'bb_pctl', 'bb_ago', 'from_low3m', 'over50', 'near250', 'near200', 'accumulation', 'not_extended', 'wyckoff']) near(x.data[k], y.data[k], `${w} ${k}`);
      if (x.id === 'ath') near(x.data.from_high, y.data.from_high, `${w} from_high`);
      if (x.id === 'sr3m') { near(x.data.level, y.data.level, `${w} level`); assert.equal(x.data.kind, y.data.kind, w); }
      if (x.id === 'tech') {
        for (const k of ['rsi', 'macd_h', 'pb', 'bear', 'bull']) near(x.data[k], y.data[k], `${w} ${k}`);
        assert.deepEqual(x.data.patterns.map((p) => [p.tf, p.name, p.confirmed]), y.data.patterns.map((p) => [p.tf, p.name, p.confirmed]), w);
      }
    }
  }
  assert.ok(compared >= 6 * CUTS.length * 7);
  assert.ok(passes > 20, `only ${passes} passing rules: the fixture would not catch a rule that never passes`);
});

test('context rules read the same on both sides', () => {
  const d = cases()[0].d;
  const ctx = { sector: { etf: 'XLK', dir: 'Ascending', leaders: [['NVDA', 'Ascending'], ['AAPL', 'Sideways'], ['MSFT', 'Ascending']] }, flow: { usd: -2.5e8, basis: '1 month' }, ath: { high: 1e9, since: '1999-01-22' }, theme: { heat: 62.5, theme_name: 'Semiconductors', theme_heat: 54.5, state: 'warming up' } };
  const c2 = { sector: { etf: 'XLF', dir: 'Sideways', leaders: [] }, flow: { usd: 1.2e9 }, theme: { heat: 80.5 } };
  const ctxJ = { console, setTimeout }; ctxJ.window = ctxJ;
  vm.runInNewContext(fs.readFileSync(path.join(root, 'jh-chart-dock-tech.js'), 'utf8'), ctxJ);
  vm.runInNewContext(fs.readFileSync(path.join(root, 'jh-buy-check.js'), 'utf8'), ctxJ);
  const PY2 = `
import json, sys
sys.path.insert(0, sys.argv[1])
import bc_rules as R
x = json.load(sys.stdin)
json.dump([R.asset_rules(x["d"], c) for c in x["ctx"]], sys.stdout, default=str)
`;
  const r = spawnSync('python3', ['-c', PY2, path.join(root, 'aws/lambdas/justhodl-buy-check/source')], { input: JSON.stringify({ d, ctx: [ctx, c2] }), maxBuffer: 1 << 26 });
  assert.equal(r.status, 0, String(r.stderr));
  const py = JSON.parse(String(r.stdout));
  [ctx, c2].forEach((cx, k) => {
    const js = JSON.parse(JSON.stringify(ctxJ.JHBuyCheck.assetRules(d, cx, ctxJ.JHDockTech)));
    for (const id of ['sector', 'flows', 'ath', 'theme']) {
      const a = js.find((x) => x.id === id), b = py[k].find((x) => x.id === id);
      assert.equal(a.ok, b.ok, `${id} ${a.why} | ${b.why}`);
      assert.equal(a.why, b.why, id);
    }
  });
  const v = ctxJ.JHBuyCheck.verdict(JSON.parse(JSON.stringify(ctxJ.JHBuyCheck.assetRules(d, ctx, ctxJ.JHDockTech))));
  assert.equal(v.of, 6);   // six required since the 50% rule became optional (2026-12-23)
  assert.ok(v.failed.includes('flows'));
});

// Khalid's brain-note principles (data/brain-check.json "wisdom", summarized ideas only) shown beside the asset rules: the two worked-out
// checks read the bars, items the checklist already reads point to their rule, the rest are listed; none of it touches the verdict.
test('brain-note principles: two worked-out checks, covered items point to rules, the rest listed', () => {
  const PYW = `
import json, sys
sys.path.insert(0, sys.argv[1])
import bc_rules2 as RL2
W = {}
for w in RL2.WISDOM:
    W.setdefault(w["placement"], []).append({"key": w["key"], "theme": w["theme"], "idea": w["idea"], "engines": w.get("engines") or [], "investor": w.get("investor") or ""})
json.dump({"wisdom": W}, sys.stdout)
`;
  const r = spawnSync('python3', ['-c', PYW, path.join(root, 'aws/lambdas/justhodl-brain-check/source')], { maxBuffer: 1 << 26 });
  assert.equal(r.status, 0, String(r.stderr));
  const ctxJ = { console, setTimeout }; ctxJ.window = ctxJ;
  vm.runInNewContext(fs.readFileSync(path.join(root, 'jh-chart-dock-tech.js'), 'utf8'), ctxJ);
  vm.runInNewContext(fs.readFileSync(path.join(root, 'jh-buy-check.js'), 'utf8'), ctxJ);
  const all = cases(), c = all.find((x) => x.id === 'XOM@0');
  const rules = ctxJ.JHBuyCheck.assetRules(c.d, { spx: c.spx }, ctxJ.JHDockTech);
  const h = ctxJ.JHBuyCheck._brain(JSON.parse(String(r.stdout)), c.d, rules, 'XOM');
  assert.match(h, /Worked out for XOM/);
  assert.match(h, /reward [0-9.]+ times the risk|no 3-month level/);
  assert.match(h, /Already read by a rule above/);
  assert.match(h, /Principles to keep in mind \(\d+\)/);
  assert.equal(ctxJ.JHBuyCheck.verdict(rules).of, 6);
  assert.match(ctxJ.JHBuyCheck._brain({}, c.d, rules, 'XOM'), /once the brain notes engine publishes/);
});

// the softer score (Khalid 2026-12-21 "Add the score") sits beside the strict verdict: market score vs its line, the asset's tested rules
test('softer score: lean buy needs the market line and half of the tested asset rules', () => {
  const ctxJ = { console, setTimeout, JHCoppGate: { gate: { of: () => ({ open: true, why: '' }) } } }; ctxJ.window = ctxJ;
  vm.runInNewContext(fs.readFileSync(path.join(root, 'jh-chart-dock-tech.js'), 'utf8'), ctxJ);
  vm.runInNewContext(fs.readFileSync(path.join(root, 'jh-buy-check.js'), 'utf8'), ctxJ);
  const c = cases().find((x) => x.id === 'XOM@410');
  const rules = ctxJ.JHBuyCheck.assetRules(c.d, { spx: c.spx }, ctxJ.JHDockTech);
  const passed = rules.filter((r) => r.ok === true).map((r) => r.id);
  const doc = (on, lr) => ({ macro: { rules: [], lean: { score: on ? 70 : 30, threshold: 50, on } }, record: { asset: { lean_rules: lr } } });
  const yes = ctxJ.JHBuyCheck._lean(doc(true, passed.slice(0, 2)), 'XOM', rules);
  assert.match(yes, /LEAN BUY/);
  // Khalid's Copp rule, 2027-01-02: closed or not read yet = no buy, whatever the score says
  ctxJ.JHCoppGate.gate.of = () => ({ open: false, why: 'Watch, not a buy: x.' });
  assert.match(ctxJ.JHBuyCheck._lean(doc(true, passed.slice(0, 2)), 'XOM', rules), /LEAN WAIT/);
  delete ctxJ.JHCoppGate.gate;
  assert.match(ctxJ.JHBuyCheck._lean(doc(true, passed.slice(0, 2)), 'XOM', rules), /LEAN WAIT/);
  assert.match(ctxJ.JHBuyCheck._lean(doc(false, passed.slice(0, 2)), 'XOM', rules), /LEAN WAIT/);
  const failed = rules.filter((r) => r.ok === false).map((r) => r.id);
  assert.match(ctxJ.JHBuyCheck._lean(doc(true, failed.slice(0, 2)), 'XOM', rules), /LEAN WAIT/);
});
