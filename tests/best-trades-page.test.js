// Khalid, 2026-12-21 22:02 UTC: "Build all three" (idea 1: best trades page - only methods that held up after 2010 may pick,
// each pick with why, its risk against reward and when to sell). The page behind /best-trades.html, its GO commands, its place
// in the tools panels and the Windows app. Fixtures are the engine's own published documents.
const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");

const root = path.join(__dirname, "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");
const BT = require("../jh-best-trades.js");
const doc = require("./fixtures/best-trades/doc.json");
const hist = require("./fixtures/best-trades/history.json");
const plain = (h) => h.replace(/<[^>]+>/g, " ").replace(/&amp;/g, "&").replace(/&#39;/g, "'").replace(/\s+/g, " ");

test("the page has its script, its engine and every section", () => {
  const html = read("best-trades.html");
  assert.match(html, /<script src="\/jh-best-trades\.js\?v=/);
  assert.match(html, /<meta name="jh-primary-engine" content="justhodl-best-trades">/);
  assert.match(html, /data-jh-own-order/);
  for (const id of ["s-picks", "s-record", "s-past", "s-methods", "s-next", "s-how"]) assert.match(html, new RegExp('id="' + id + '"'));
  for (const m of html.matchAll(/href="\/([a-z-]+\.html)"/g)) assert.ok(fs.existsSync(path.join(root, m[1])), m[1]);
});

test("the market read comes first and a risk off day says don't buy yet", () => {
  const w = plain(BT.bannerHtml(Object.assign({}, doc, { market: Object.assign({}, doc.market, { action: "wait" }), held: { position: "cash", since: "2026-11" } })));
  assert.match(w, /Don't buy yet/);
  assert.match(w, /holds Treasury bills, not these trades , as it has since the end of November 2026/);
  const b = plain(BT.bannerHtml(Object.assign({}, doc, { market: Object.assign({}, doc.market, { action: "buy" }) })));
  assert.match(b, /^ ?Buy /);
  assert.ok(doc.market.reads.length >= 4 && doc.market.reads.every((r) => fs.existsSync(path.join(root, r.page.slice(1)))));
});

test("S&P 500 first, then every trade with its reasons, its bad and good case and its sell plan", () => {
  const h = BT.listHtml(doc), rows = h.split("<div class='bt-row").slice(1);
  assert.strictEqual(rows.length, doc.picks.length + 1);
  assert.match(rows[0], /^ bench' data-t='SPY'/);
  doc.picks.forEach((p, i) => {
    const r = rows[i + 1];
    assert.ok(r.includes("data-t='" + p.t + "'") && r.includes("Bad case") && r.includes("Sell at the month end"), p.t);
    for (const w of p.why) assert.ok(plain(r).includes(w.replace(/"/g, "&quot;")), w);
  });
  assert.ok(doc.picks.every((p) => p.bad_3m < 0 && p.good_3m > 0 && p.why.length >= 1 && p.px > 0));
  const rr = doc.picks.map((p) => p.reward_risk);
  assert.deepStrictEqual(rr, rr.slice().sort((a, b) => b - a));
  assert.ok(!doc.picks.some((p) => ["SPY", "IVV", "VOO"].includes(p.t)));
  const sc = BT.scaleOf(doc);
  assert.ok(sc[0] < Math.min(...doc.picks.map((p) => p.bad_3m)) && sc[1] > Math.max(...doc.picks.map((p) => p.good_3m)));
});

test("the page says plainly whether the list beats the S&P 500", () => {
  const v = BT.verdictHtml(doc), l = doc.record.late;
  assert.strictEqual(v.good, doc.record.beats_spx.proven);
  if (l.rule.cagr <= l.spx.cagr && l.rule.sharpe <= l.spx.sharpe) assert.match(plain(v.html), /No, not since 2011/);
  const flip = JSON.parse(JSON.stringify(doc)); flip.record.beats_spx = { growth: true, per_risk: false, proven: false };
  assert.match(plain(BT.verdictHtml(flip).html), /Not proven/);
  assert.match(plain(BT.statsHtml(doc)), /S&P 500, dividends in .* Best trades list .* without the market switch/);
  assert.strictEqual((BT.gridHtml(doc).match(/<tr/g) || []).length, doc.record.grid.length + 2);
  assert.strictEqual((BT.gridHtml(doc).match(/chosen</g) || []).length, 1);
});

test("history since 1996 with a change on a year, and every past list opens", () => {
  assert.strictEqual(hist.curve[0][0], "1996-02");
  assert.strictEqual(hist.yoy[0][0], "1997-02");
  assert.ok(hist.curve.length >= 360 && hist.picks.length >= 360);
  const p = plain(BT.pastHtml(hist, "2008-10"));
  assert.match(p, /S&P 500 benchmark/);
  assert.match(p, /Average of the names/);
  assert.match(BT.pastHtml(hist, "1990-01"), /No list/);
  assert.match(BT.yearsHtml(doc.record.years), /<td>1996 \(11 months\)/);
});

test("only methods that beat their own field after 2010 may pick, and the ones left out are shown", () => {
  assert.deepStrictEqual(doc.methods.map((m) => m.id), ["vmq", "etf", "asset", "theme", "score"]);
  const h = plain(BT.methodsHtml(doc));
  assert.match(h, /Tested the same way and left out/);
  assert.ok(doc.not_picking.every((x) => x[2] < x[3] && h.includes(x[0])));
});

test("GO, the tools panels and the Windows app open it", () => {
  const go = read("jh-chart-bbgo.js");
  for (const id of ["TRADES", "TRREC"]) assert.match(go, new RegExp('id: "' + id + '"[^\\n]*href: "/best-trades\\.html'));
  const T = require("../jh-tool-cats.js");
  assert.strictEqual(T.cats.find((c) => c.id === "t-buy").links[0][0], "/best-trades.html#s-picks");
  assert.strictEqual(T.cats.find((c) => c.id === "t-picks").links[0][0], "/best-trades.html");
  assert.match(read("desktop/registry.json"), /"page:\/best-trades\.html\|Best trades today/);
  assert.match(read("desktop/e2e/app.e2e.mjs"), /19k-best-trades/);
});
