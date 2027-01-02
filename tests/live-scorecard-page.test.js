// Khalid, 2026-12-21 22:02 UTC: "Build all three", the second: "log every pick and final decision from today against the S&P 500, so you
// see what works on real calls and not only in history tests". The page behind /live-scorecard.html (jh-live-scorecard.js).
// The fixtures are the engine's own output over invented prices (tests of the engine: aws/lambdas/justhodl-live-scorecard/tests).
const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");
const root = path.join(__dirname, "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");
const LS = require("../jh-live-scorecard.js");
const fx = (n) => JSON.parse(read("tests/fixtures/live-scorecard/" + n + ".json"));
const later = fx("later-doc"), laterCalls = LS.unpack(fx("later-calls")), day0 = fx("day0-doc"), day0Calls = LS.unpack(fx("day0-calls"));
const names = Object.fromEntries(later.rows.map((r) => [r.id, r.name]));
const clean = (h) => { assert.doesNotMatch(h, /undefined|NaN|\[object|null/); return h; };

test("the page has its sections, says live results are apart from history tests, and loads its script", () => {
  const h = read("live-scorecard.html");
  for (const id of ["s-today", "s-board", "s-race", "s-timing", "s-agree", "s-decisions", "s-bw", "s-heat", "s-calls", "s-log", "s-older", "s-method"]) assert.match(h, new RegExp('id="' + id + '"'));
  assert.match(h, /<script src="\/jh-live-scorecard\.js\?v=/);
  assert.match(h, /<meta name="jh-primary-engine" content="justhodl-live-scorecard">/);
  assert.match(h, /own column and never mixed in/);
  assert.match(h, /data-ls-view="yoy"/);
});

test("S&P 500 is first in every table, then the leaders", () => {
  const b = clean(LS.boardHtml(later, "all"));
  assert.ok(b.indexOf("<tr class='bench'") < b.indexOf("<tr data-id="));
  const order = [...b.matchAll(/data-id='([^']+)'/g)].map((m) => m[1]), lead = order.map((id) => later.rows.find((r) => r.id === id).lead);
  assert.strictEqual(order.length, later.rows.length);
  let seenNull = false;
  lead.forEach((x, i) => { if (x == null) seenNull = true; else { assert.ok(!seenNull); if (i) assert.ok(lead[i - 1] >= x); } });
  for (const h of [LS.decisionsHtml(later), LS.callsHtml(laterCalls, names, 50, later), LS.heatHtml(later), LS.olderHtml(later.older), LS.timingHtml(later), LS.agreeHtml(laterCalls, names)]) {
    clean(h); const i = h.search(/class='[^']*bench'/); assert.ok(i > 0 && i < 1400, "S&P 500 near the top");
  }
  assert.strictEqual([...LS.boardHtml(later, "Market timing").matchAll(/data-id=/g)].length, later.rows.filter((r) => r.family === "Market timing").length);
});

test("sorting: any column, blanks last both ways", () => {
  for (const k of ["ret", "right", "w7", "calls"]) for (const dir of ["asc", "desc"]) {
    const v = LS.sortRows(later.rows, k, dir).map((r) => k === "right" ? (r.graded ? r.right / r.graded : null) : k === "w7" ? ((r.windows || {})[7] || {}).lead ?? null : r[k] ?? null);
    const n = v.findIndex((x) => x == null), a = n < 0 ? v : v.slice(0, n); assert.ok(n < 0 || v.slice(n).every((x) => x == null), k);
    a.forEach((x, i) => i && assert.ok(dir === "asc" ? a[i - 1] <= x : a[i - 1] >= x, k + dir));
  }
});

test("a sell is right when the name did worse; its lead has the opposite sign", () => {
  assert.ok(Math.abs(LS.lead({ s: "sell", ret: -0.05, ben: 0.02 }) - 0.07) < 1e-12);
  assert.ok(Math.abs(LS.lead({ s: "buy", ret: -0.05, ben: 0.02 }) + 0.07) < 1e-12);
  assert.strictEqual(LS.lead({ s: "buy" }), null);
  for (const e of laterCalls) if (e.ok != null && Math.abs(LS.lead(e)) > 1e-9) assert.strictEqual(e.ok, LS.lead(e) > 0 ? 1 : 0, e.k);
});

test("the young record says so, and nothing is called working before the line", () => {
  for (const d of [later, day0]) { const t = clean(LS.tilesHtml(d)); assert.match(t, /Day \d+ of 126/); assert.match(t, /can be luck/); assert.doesNotMatch(LS.boardHtml(d, "all"), />WORKING<|>NOT WORKING</); }
  assert.match(LS.tilesHtml(day0), /none has a result yet/);
});

test("the first day, before any close, still draws every section", () => {
  const n0 = Object.fromEntries(day0.rows.map((r) => [r.id, r.name]));
  for (const h of [LS.boardHtml(day0, "all"), LS.decisionsHtml(day0), LS.macroHtml(day0), LS.heatHtml(day0), LS.timingHtml(day0), LS.agreeHtml(day0Calls, n0), LS.callsHtml(day0Calls, n0, 60, day0), LS.bestWorstHtml(day0Calls, n0), LS.logHtml(day0), LS.changesHtml(day0, n0), LS.methodHtml(day0), LS.detailHtml(day0, day0.rows[0], day0Calls, n0)]) assert.ok(clean(h).length > 60);
  assert.match(LS.callsHtml(day0Calls, n0, 60, day0), /next close/);
});

test("calls: failed ones are shown beside the ones that worked, and the filters find them", () => {
  const bw = clean(LS.bestWorstHtml(laterCalls, names));
  assert.ok(bw.indexOf("Best calls so far") > 0 && bw.indexOf("Worst calls so far") > 0);
  const wrong = LS.filterCalls(laterCalls, { state: "wrong" }), right = LS.filterCalls(laterCalls, { state: "right" });
  assert.ok(wrong.length > 0 && right.length > 0 && wrong.every((e) => e.ok === 0));
  assert.ok(LS.filterCalls(laterCalls, { q: "spy" }).every((e) => e.k === "SPY"));
  assert.ok(LS.filterCalls(laterCalls, { side: "sell" }).every((e) => e.s === "sell"));
  assert.match(LS.callsHtml(laterCalls, names, 5, later), /Show more \(\d+ left\)/);
});

test("a wide net opens as one basket with its best and worst names", () => {
  const w = fx("later-calls").wide, r = later.rows.find((x) => x.id === "sell_watch");
  assert.match(clean(LS.detailHtml(later, r, laterCalls, names, w)), /followed as one basket/);
  assert.match(clean(LS.detailHtml(day0, day0.rows.find((x) => x.id === "lean_buy"), day0Calls, names, fx("day0-calls").wide)), /once there are results/);
});

test("race: lines share one scale with the S&P 500 and the lead view flips sell lists", () => {
  const v = LS.series(later, ["opp", "dec_sell"], "value"), l = LS.series(later, ["opp", "dec_sell"], "lead");
  assert.deepStrictEqual(v.map((s) => s.id), ["spx", "bills", "opp", "dec_sell"]);
  assert.deepStrictEqual(l.map((s) => s.id), ["opp", "dec_sell"]);
  const last = later.dates.length - 1, r = later.rows.find((x) => x.id === "opp"), q = later.rows.find((x) => x.id === "dec_sell");
  assert.strictEqual(Math.sign(l[0].v[last]), Math.sign(r.lead)); assert.strictEqual(Math.sign(l[1].v[last]), Math.sign(q.lead));
});

test("agreement: a name on several lists counts each list once, sells apart from buys", () => {
  const a = LS.agree([{ k: "XLV", s: "buy", q: "a" }, { k: "XLV", s: "buy", q: "b" }, { k: "GLD", s: "sell", q: "c" }, { k: "GLD", s: "buy", q: "d", t1: "x" }, { k: "SPY", s: "sell", q: "c" }]);
  assert.deepStrictEqual(a.up.map((x) => x.k), ["XLV"]); assert.deepStrictEqual(a.down.map((x) => x.k), ["GLD"]); assert.strictEqual(a.spy.s.length, 1);
});

test("macro calls and the log read plainly", () => {
  const m = clean(LS.macroHtml(later)); assert.match(m, /going its way|against it|waiting for new data/);
  assert.match(LS.logHtml(later), /Unbroken/);
  assert.match(LS.logHtml({ log: { ok: false, broken_at: "x.json.gz", total: 2, parts: [] } }), /Broken at x\.json\.gz/);
});

test("GO, the tools icons and the Windows app open it", () => {
  assert.match(read("jh-chart-bbgo.js"), /\{ id: "LIVE", n: "[^"]+", g: "Ideas & discovery", href: "\/live-scorecard\.html" \}/);
  const T = require("../jh-tool-cats.js");
  for (const id of ["t-score", "t-decide"]) assert.ok(T.cats.find((c) => c.id === id).links.some((l) => /^\/live-scorecard\.html/.test(l[0])), id);
  assert.strictEqual(read("jh-tool-cats.js"), read("desktop/src/shared/toolcats.js"));
  assert.match(read("desktop/registry.json"), /page:\/live-scorecard\.html\|/);
});

test("the first entry says every call is new, calls without a result keep the page's own order, and signals never read show no date", () => {
  const n0 = Object.fromEntries(day0.rows.map((r) => [r.id, r.name]));
  assert.match(LS.changesHtml({ ...day0, opened: [], opened_n: 0, log: { total: 1 } }, n0), /first entry, so all [\d,]+ calls are new/);
  const ids = day0.sources.map((s) => s.id), seen = [...LS.callsHtml(day0Calls, Object.fromEntries(ids.map((i) => [i, "L:" + i])), 9999, day0).matchAll(/<td>L:(\w+)/g)].map((m) => ids.indexOf(m[1]));
  assert.ok(seen.length > 10 && seen.every((x, i) => !i || seen[i - 1] <= x), "best trades, then final decisions, then the rest");
  assert.doesNotMatch(LS.timingHtml({ rows: [{ id: "a", name: "A", kind: "timing", expo: null, since: null }] }), /since/);
});
