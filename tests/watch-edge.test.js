"use strict";
const test = require("node:test"), assert = require("node:assert/strict");
const W = require("../jh-watch-edge.js");
const band = (u, v) => [[u, 700], v.map((x) => [x, 100])];
const topic = (o) => ({ id: "fall", g: "CR", q: "Is a large fall in stocks near?", hi: "Your crash lists are warning", lo: "Your crash lists are calm", hit: "the S&P 500 fell 10% or more within 26 weeks", bad: 1, o: "fall", s: "spx", sign: -1, h: 26, now: 89.5, m: 60, y: 63.4, n: 2, cut: 2011, from: 1970,
  lists: [["1", "SWAN", "Black swan <b>", "Black swan risk is high", 1], ["2", "NFCI", "Conditions", "Conditions are easing", -1]], odds: [band(.19, [.145, .085, .15, .257, .358]), band(.179, [.077, .147, .158, .294, .264])], v: "held", t: [2.5, 2.4], own: [1.2, 2.6], ideas: [],
  hist: { d0: 9500, step: 14, v: Array.from({ length: 700 }, (_, i) => i % 100), p: Array.from({ length: 700 }, (_, i) => 1000 + i) }, ...o });
const doc = { topics: [topic(), topic({ id: "gold", q: "Do the signs favor gold?", hi: "The signs favor gold", lo: "The signs are against gold", hit: "gold was higher 13 weeks later", bad: 0, o: "gold", s: "gold", now: 4, v: "no" })], pages: { "alarm-board": ["fall"], metals: ["gold", "fall"] } };
const edge = { engines: [{ page: "alarm-board", what: "early signs on", topic: { id: "fall", cut: 2011, adds: true, alone: .16, both: .26 } }, { page: "metals", what: "x", topic: { id: "gold", cut: 2011, adds: false, alone: .1, both: .2 } }] };
test("an engine's page says the call, what followed, the usual odds and both periods", () => {
  const h = W.html(doc, edge, W.page("/alarm-board.html"));
  for (const x of ["Your crash lists are warning", "<b>26%</b> of the time since 2011 and 36% before", "18% and 19%", "held up in both periods", "They add to this engine", "falls 10% or more", "Black swan risk is high", "Black swan &lt;b&gt;"]) assert.ok(h.includes(x), x);
  assert.ok(!/NaN|undefined/.test(h));
});
test("the page's own subject comes first, and a link that did not hold is called a view", () => {
  const h = W.html(doc, edge, "metals"); assert.ok(h.indexOf("Do the signs favor gold?") < h.indexOf("Is a large fall"));
  assert.ok(h.includes("treat it as a view, not a forecast")); assert.ok(!h.includes("They add to this engine"));
});
test("no page, no document, nothing shown", () => { assert.equal(W.html(doc, edge, "books"), ""); assert.equal(W.html(null, null, "alarm-board"), ""); assert.equal(W.page("/crypto/"), "crypto"); });
test("the words follow the reading", () => {
  assert.equal(W.say(topic({ now: 50 })), "No clear answer today"); assert.equal(W.say(topic({ now: 65 })), "Leaning: your crash lists are warning"); assert.equal(W.say(topic({ now: 10 })), "Your crash lists are calm");
});
test("grey, warning and calm parts of the market's line are each a whole path", () => { const h = W.full(topic(), null, {}); const P = [...h.matchAll(/<path d='([^']+)'/g)].map((m) => m[1]); assert.equal(P.length, 3); for (const p of P) assert.ok(p.startsWith("M")); });

test("the line under the title says the answer and what followed", () => { const h = W.strip(topic()); for (const x of ["Your crash lists are warning", "26% of the time", "usual 18%", "See the lists"]) assert.ok(h.includes(x), x); assert.ok(!/NaN|undefined/.test(h)); });
