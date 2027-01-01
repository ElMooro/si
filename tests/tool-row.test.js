"use strict";
// The site's small buttons stand in one row under the title, never over a chart's newest data.
const test = require("node:test"), assert = require("node:assert/strict"), fs = require("node:fs"), path = require("node:path"), vm = require("node:vm");
const root = path.join(__dirname, ".."), src = fs.readFileSync(path.join(root, "jh-tool-row.js"), "utf8");
function load(p, search) { let timers = 0; const win = { document: { documentElement: {} }, location: { pathname: p, search: search || "" }, setInterval() { timers++; return 1; }, clearInterval() {} }; win.window = win; vm.runInNewContext(src, win); return { win, timers: () => timers }; }
test("it works on engine pages and leaves the chart, the home page, his own pages and embedded parts alone", () => {
  for (const p of ["/bonds.html", "/repo", "/ciss.html", "/charts.html", "/crypto/index.html"]) assert.equal(load(p).timers(), 1, p);
  for (const p of ["/", "/index.html", "/chart.html", "/chart", "/khalid.html", "/khalid/index.html", "/khalidrisk.html"]) assert.equal(load(p).timers(), 0, p);
  assert.equal(load("/bonds.html", "?embed=2").timers(), 0);
});
test("every button it moves exists under that name, and the sidebar brings the file", () => {
  const all = ["jh-post-x.js", "jh-page-ai.js", "jh-engine-data.js", "tenor-signals.js", "liquidity-pulse.js", "liquidity-credit.js", "jh-ai-insights.js"].map(f => fs.readFileSync(path.join(root, f), "utf8")).join("\n");
  for (const w of ["jhpx-btn", "jhpai-fab", "jed-jump", "jh-tenor-pill", "jh-liq-pill", "jh-lce-pill", "jhi-fab"]) { assert.ok(src.includes(w), w); assert.ok(all.includes(w), w); }
  assert.match(fs.readFileSync(path.join(root, "sidebar.js"), "utf8"), /\/jh-tool-row\.js\?v=/);
});
test("on a phone the side handles draw back while reading down and return on the way up", () => {
  const away = load("/index.html").win.JHToolRow.away;
  assert.equal(away(300, 200, false), true);   // reading down: a sliver is left
  assert.equal(away(303, 300, true), true);    // a small move changes nothing
  assert.equal(away(260, 300, true), false);   // back up: out again
  assert.match(src, /wr-handle:not\(\[aria-expanded=true\]\)/); assert.match(src, /jhnav-handle:not\(\.jhnav-open\)/);
});
