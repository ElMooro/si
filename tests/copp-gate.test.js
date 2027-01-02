"use strict";
// jh-copp-gate.js: Khalid's buy rule on the pages (2027-01-02), the page half of aws/shared/copp_gate.py.
const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const { spawnSync } = require("node:child_process");
const R = path.join(__dirname, "..");
const C = require(path.join(R, "jh-copp-gate.js"));
const NOW = Date.parse("2027-01-02T12:00:00Z");
const say = (s) => ({ s, since: "2026-10-16" });
const head = (spx, sector, dxy, until) => ({ good_until: until || "2027-01-10T23:59:00Z", market: { spx: say(spx), dxy: say(dxy) }, sectors: [Object.assign(say(sector), { t: "XLK", name: "Technology" })] });
const names = (own) => ({ rows: { AAA: ["s", "XLK", own, "2026-10-16"], LOST: ["s", null, "r", null], NEWCO: ["s", "XLK", "y", null], "BRK.B": ["s", "XLK", own, "2026-10-16"], SPY: ["f", null, own, "2026-10-16"], GLD: ["o", null, own, "2026-10-16"], BIL: ["c", null, null, null] } });

test("the page gives the same answer as the engines, for every mix of readings", () => {
  const cases = [], T = ["AAA", "BRK-B", "LOST", "NEWCO", "NEVER", "SPY", "GLD", "BIL"];
  for (const spx of ["r", "f", null]) for (const sec of ["r", "f", null]) for (const own of ["r", "f"]) for (const dxy of ["r", "f", null]) for (const until of [null, "2027-01-01T00:00:00Z"]) cases.push({ h: head(spx, sec, dxy, until), n: names(own) });
  const py = "import json,sys;sys.path.insert(0,'aws/shared');import copp_gate as G;d=json.load(sys.stdin);print(json.dumps([[ (lambda v:[v['open'],v['by'],v['why']])(G.Gate(c['h'],c['n'],d['now']).of(t)) for t in d['t']] for c in d['c']]))";
  const run = spawnSync("python3", ["-c", py], { cwd: R, input: JSON.stringify({ c: cases, t: T, now: NOW / 1000 }), encoding: "utf8" });
  assert.equal(run.status, 0, run.stderr);
  const want = JSON.parse(run.stdout);
  cases.forEach((c, i) => { const g = new C.Gate(c.h, c.n, NOW); T.forEach((t, k) => { const v = g.of(t); assert.deepEqual([v.open, v.by, v.why], want[i][k], t + " " + JSON.stringify(c.h)); }); });
});

test("coins and currencies keep their own rules, an index follows itself", () => {
  const g = new C.Gate(head("f", "r", "r"), names("r"), NOW);
  for (const t of ["BTC-USD", "GC=F", "EURUSD=X"]) assert.equal(g.of(t).open, true, t);
  assert.deepEqual(g.of("^GSPC").by, ["spx", "dxy", "own"]);
});

test("the line says what is closed and why, and a missing reading is closed", () => {
  const shut = new C.Gate(head("f", "r", "r"), names("r"), NOW), only = new C.Gate(head("f", "r", "f"), names("r"), NOW), open = new C.Gate(head("r", "r", "f"), names("r"), NOW);
  assert.match(C.bar(shut, ["AAA", "SPY", "GLD"]), /No stock or fund buys now.*S&amp;P 500 Copp falling since Oct 16, 2026.*dollar Copp rising since Oct 16, 2026.*Of the 3 names here, 3 have/);
  assert.match(C.bar(only, []), /^<b>No stock buys now/); assert.match(C.bar(open, []), /are open/); assert.match(C.bar(new C.Gate(null, null, NOW), []), /missing or too old/);
  assert.match(C.bar(shut, [], true), /Both wait for the S&amp;P 500's Copp to rise and the dollar's to fall/);
});

test("three marks for a stock, two for a stock fund, one for a gold fund", () => {
  const g = new C.Gate(head("f", "r", "r"), names("r"), NOW);
  assert.deepEqual(["AAA", "SPY", "GLD"].map((t) => C.marks(g.of(t)).n), [3, 2, 1]);
  assert.match(C.tip(g.of("AAA")), /AAA is to watch, not to buy\. Copp of the S&P 500: falling, its sector XLK: rising, AAA itself: rising, the dollar: rising\./);
});

test("a buy written into a longer line becomes watch only for a closed name", () => {
  const g = new C.Gate(head("r", "r", "f"), { rows: { AAA: ["s", "XLK", "r"], BBB: ["s", "XLK", "f"] } }, NOW);
  assert.equal(C.soften("sell AAA · buy BBB × 1.5", g), "sell AAA · watch BBB × 1.5"); assert.equal(C.soften("sell BBB · buy AAA", g), "sell BBB · buy AAA");
});

test("every page on the list exists, the drawer loads the file, and nothing is drawn over a chart", () => {
  const src = fs.readFileSync(path.join(R, "jh-copp-gate.js"), "utf8"), list = /PAGES = \/\^\\\/\(([^)]*)\)/.exec(src)[1].split("|");
  for (const p of list) assert.ok(fs.existsSync(path.join(R, p + ".html")), p);
  for (const p of ["best-trades", "asset-picker", "pick-models", "combined-score", "regime-board", "investor-styles", "katlin", "fortress", "opportunity-finder", "buy-check", "buy-screener", "ways-in", "decisions", "leaders", "whats-hot", "boom-signs", "ai"]) assert.ok(C.pages.test("/" + p + ".html") && C.pages.test("/" + p), p);
  assert.match(fs.readFileSync(path.join(R, "jh-nav-drawer.js"), "utf8"), /jh-copp-gate\.js/);
  assert.match(src, /\[class\*='chart'\]/); assert.doesNotMatch(src, /position:\s*(absolute|fixed)/);
});
