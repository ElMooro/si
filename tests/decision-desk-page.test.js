// Khalid, 2026-12-21 14:45 UTC: "unifiying different data from different engines and pages to come with with one unified decision
// ... Analyze them all , rank them based on their importance and grade them all and finally come up with one final conclusion".
// The page behind /decisions.html (jh-decision-desk.js), its icon under GO, the GO codes and the Windows app.
const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");

const root = path.join(__dirname, "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");
const DD = require("../jh-decision-desk.js");
const doc = require("./fixtures/decision-desk/doc.json");
const hist = require("./fixtures/decision-desk/history.json");

test("the page has its numbered sections and loads its script", () => {
  const html = read("decisions.html");
  for (const id of ["s-today", "s-topics", "s-engines", "s-history", "s-record", "s-sectors", "s-method"]) assert.match(html, new RegExp('id="' + id + '"'));
  assert.match(html, /<script src="\/jh-decision-desk\.js\?v=/);
  assert.match(html, /<meta name="jh-primary-engine" content="justhodl-decision-desk">/);
  assert.match(html, /data-dd-hv="yoy"/);   // change on a year view
});

test("the conclusion leads with a stance, then favor and reduce lists", () => {
  const h = DD.conclusionHtml(doc);
  assert.match(h, new RegExp(doc.conclusion.stance.toUpperCase()));
  for (const f of doc.conclusion.favor) assert.ok(h.includes(f.short), f.short);
  assert.match(DD.statusHtml(doc), /engine readings graded/);
});

test("markets come first with the S&P 500 at the top; reward table pins the S&P 500", () => {
  const order = DD.topicOrder(doc.topics);
  assert.strictEqual(order[0].id, "spy");
  assert.strictEqual(order[0].group, "Markets");
  assert.strictEqual(order.find((t) => t.group === "Macro").id, "risk");
  assert.strictEqual(DD.rewardOrder(doc.conclusion.reward_risk)[0].id, "spy");
  const rest = DD.rewardOrder(doc.conclusion.reward_risk).slice(1).map((r) => r.reward_risk).filter((x) => typeof x === "number");
  for (let i = 1; i < rest.length; i++) assert.ok(rest[i - 1] >= rest[i], "leaders first");
  const tiles = DD.tilesHtml(doc);
  assert.strictEqual((tiles.match(/class='pm-tile dd-tile'/g) || []).length, doc.topics.length);
  assert.ok(tiles.indexOf("data-dd-topic='spy'") < tiles.indexOf("data-dd-topic='risk'"));
});

test("every engine on a topic is listed by rank with its grade", () => {
  const t = doc.topics.find((x) => x.id === "spy");
  const h = DD.enginesHtml(t);
  const first = t.engines[0], last = t.engines[t.engines.length - 1];
  assert.ok(h.indexOf(first.name) < h.indexOf(last.name));
  assert.match(h, /class='dd-g'/);
  for (const g of "ABCDEF") assert.match(DD.gradeTag(g), new RegExp(">" + g + "<"));
  assert.match(DD.recordHtml(doc), /S&amp;P 500|US stocks/);
  assert.match(DD.sectorsHtml(doc), /Favor/);
});

test("history since 1996 with a change on a year", () => {
  assert.strictEqual(hist.months[0], "1996-01");
  const y = DD.yoyDiff(hist.months, hist.topics.spy);
  assert.strictEqual(y[0][0], "1997-01");
  assert.strictEqual(hist.topics.spy.length, hist.months.length);
});

test("an icon under GO, GO codes and the Windows app all point at it", () => {
  const T = require("../jh-tool-cats.js");
  const c = T.cats.find((x) => x.id === "t-decide");
  assert.ok(c && c.links[0][0] === "/decisions.html#s-today");
  assert.match(read("jh-chart-bbgo.js"), /id: "DECIDE", n: "Final decisions/);
  assert.match(read("desktop/registry.json"), /page:\/decisions\.html\|Final decisions/);
  assert.match(read("desktop/e2e/app.e2e.mjs"), /'t-decide', \/Final decisions\//);
});

// Khalid, 2026-12-21 16:37 UTC: "Improve it even further. Keep whats in there dont change it. Just add things to it that would
// improve it and add visuals to process all the data easily. I love visuals" (jh-decision-desk.js 1.1.0).
test("the new visual sections sit beside every section that was there", () => {
  const html = read("decisions.html");
  for (const id of ["s-glance", "s-overall", "s-map", "s-heat", "dd-meter", "dd-rmap", "dd-gmix", "dd-agree", "dd-stchart", "dd-strec", "dd-pull", "dd-emap", "dd-heat", "dd-recviz", "dd-secviz"])
    assert.match(html, new RegExp('id="' + id + '"'), id);
  for (const id of ["dd-head", "dd-reward", "dd-tiles", "dd-engines", "dd-hist", "dd-record", "dd-sectors"]) assert.match(html, new RegExp('id="' + id + '"'), id);
  assert.match(html, /data-dd-sv="yoy"/);
  assert.match(html, /data-dd-hm="yoy"/);
  const secs = [...html.matchAll(/data-jh-sec="(\d+)"/g)].map((m) => +m[1]);
  assert.deepStrictEqual(secs, secs.map((_, i) => i + 1), "sections numbered in page order");
  assert.ok(html.indexOf('id="s-today"') < html.indexOf('id="s-glance"'), "the conclusion still comes first");
});

test("every call on one scale: S&P 500 first, then markets from most favored, then macro", () => {
  const order = DD.meterOrder(doc);
  assert.strictEqual(order[0].id, "spy");
  const mk = order.filter((t) => t.group === "Markets").slice(1).map((t) => t.score).filter((x) => typeof x === "number");
  for (let i = 1; i < mk.length; i++) assert.ok(mk[i - 1] >= mk[i]);
  const lastMarket = order.map((t) => t.group).lastIndexOf("Markets");
  assert.ok(order.findIndex((t) => t.group === "Macro") > lastMarket, "macro calls after every market");
  const h = DD.meterHtml(doc);
  assert.ok(h.indexOf("data-dd-go='spy'") < h.indexOf("data-dd-go='risk'"));
  assert.ok(!/NaN|undefined/.test(h));
  assert.ok(!order.some((t) => t.id === "sectors"));
});

test("reward map, grade ring, agreement and pull draw from the decisions without gaps", () => {
  const svg = DD.rewardMapSvg(doc);
  assert.match(svg, /^<svg/);
  assert.strictEqual((svg.match(/<circle/g) || []).length, doc.conclusion.reward_risk.filter((r) => typeof r.expected_3m === "number" && typeof r.vol_3m === "number").length);
  const ring = DD.gradeDonutSvg(doc.counts);
  assert.match(ring, new RegExp(">" + doc.counts.readings + "<"));
  const ag = DD.agreeRows(doc);
  assert.strictEqual(ag[0].t.id, "spy");
  const spx = doc.topics.find((t) => t.id === "spy");
  const wsum = spx.engines.filter((e) => e.w > 0).reduce((a, e) => a + Math.abs(e.pull || 0), 0);
  assert.ok(Math.abs(ag[0].up + ag[0].dn - wsum) < 1e-9);
  const p = DD.pullHtml(spx);
  assert.match(p, /What pushes the S&amp;P 500 decision/);
  for (const h of [DD.agreeHtml(doc), DD.gradeMixHtml(doc), p, DD.timingHtml(doc), DD.sectorBarsHtml(doc)]) assert.ok(!/NaN|undefined|\[object/.test(h));
});

test("engine map: weighted engines first, FRED readings by series, cells open their topic", () => {
  const E = DD.engineMap(doc);
  const firstUnweighted = E.rows.findIndex((r) => !(r.w > 0));
  assert.ok(firstUnweighted > 0);
  assert.ok(E.rows.slice(firstUnweighted).every((r) => !(r.w > 0)));
  assert.ok(!E.rows.some((r) => r.name === "FRED"));
  assert.strictEqual(E.topics[0].id, "spy");
  const h = DD.engineMapHtml(doc);
  assert.match(h, /data-dd-emall/);
  assert.match(DD.engineMapHtml(doc, true), /class='dd-ecell' data-dd-go=/);
});

test("overall call since 1996 follows today's stance rule, and its record splits the training years from the test", () => {
  assert.strictEqual(DD.stanceOf(0.3, 0.3, 0.1), "Offensive");
  assert.strictEqual(DD.stanceOf(-0.3, -0.3, 0.1), "Defensive");
  assert.strictEqual(DD.stanceOf(-0.3, 0.3, 0.1), "Cautious");
  assert.strictEqual(DD.stanceOf(0.3, 0.0, 0.1), "Balanced, leaning in");
  assert.strictEqual(DD.stanceOf(0.05, -0.05, 0.1), "Balanced");
  const ss = DD.stanceSeries(hist, doc);
  assert.strictEqual(ss.length, hist.months.length);
  const last = ss.filter((s) => s.stance).pop();
  const T = {}; doc.topics.forEach((t) => (T[t.id] = t));
  if (T.spy.call !== "mixed" || T.risk.call !== "mixed") assert.ok(["Offensive", "Defensive", "Cautious", "Balanced, leaning in", "Balanced"].includes(last.stance));
  const rec = DD.stanceRecord(hist, doc);
  assert.strictEqual(rec.length, 5);
  const n = rec.reduce((a, r) => a + (r.train ? r.train.n : 0) + (r.test ? r.test.n : 0), 0);
  assert.ok(n > 300 && n <= hist.months.length - 3);
  const now = DD.stanceNow(hist, doc);
  assert.ok(now.months >= 1 && now.total > 300);
  assert.ok(!/NaN|undefined/.test(DD.stanceRecordHtml(hist, doc) + DD.stanceSummaryHtml(hist, doc)));
  const heat = DD.heatRows(doc, hist, "score");
  assert.strictEqual(heat[0].t.id, "spy");
  assert.strictEqual(heat[0].vals.length, hist.months.length);
  assert.strictEqual(DD.heatRows(doc, hist, "yoy")[0].vals[11], null);
});
