"use strict";
const test = require("node:test"), assert = require("node:assert/strict"), fs = require("node:fs"), path = require("node:path");
const W = require("../jh-watch-edge.js");
const q = (adds) => ({ from: 1996, cut: 2011, t: [2.6, 3.3], r: [1.9, 12.6], adds, alone: .1609, both: .2638 });
const doc = { fall: { usual: .1792, lists: [["1", "CHIL", "Chile, early warning"], ["2", "KOR", "South Korea <b>"]] }, up: { usual: .0274, lists: [["3", "CNS", "Consumers"]] },
  engines: [{ page: "alarm-board", what: "early signs on", fall: q(true), up: { ...q(false) } }, { page: "vol-desk", what: "VIX", fall: q(false) }] };
test("an engine the lists help says both odds, the usual one and the record", () => {
  const h = W.html(doc, W.page("/alarm-board.html"));
  for (const x of ["16%", "26%", "usual 18%", "t 2.6 before 2011, 3.3 since", "South Korea &lt;b&gt;"]) assert.ok(h.includes(x), x);
  assert.ok(!h.includes("next 13 weeks"));
});
test("an engine they do not help shows nothing", () => { assert.equal(W.html(doc, "vol-desk"), ""); assert.equal(W.html(doc, "books"), ""); assert.equal(W.html(null, "vol-desk"), ""); });
test("the page list in the menu file, the test and the pages agree", () => {
  const root = path.join(__dirname, ".."), nav = fs.readFileSync(path.join(root, "jh-nav-drawer.js"), "utf8"), py = fs.readFileSync(path.join(root, "scripts/watch_barometers/edge.py"), "utf8");
  const a = /\(alarm-board\|([a-z0-9|-]+)\)/.exec(nav)[0].slice(1, -1).split("|").sort(), b = [...py.matchAll(/^    \("([a-z0-9-]+)", "/gm)].map((m) => m[1]).sort();
  assert.deepEqual(a, b); for (const p of a) assert.ok(fs.existsSync(path.join(root, p + ".html")), p);
});
