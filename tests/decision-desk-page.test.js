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
