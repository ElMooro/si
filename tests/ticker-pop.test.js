"use strict";
const test = require("node:test"), assert = require("node:assert/strict"), fs = require("node:fs"), path = require("node:path");
const R = path.join(__dirname, ".."), read = (f) => fs.readFileSync(path.join(R, f), "utf8");
test("a click on a ticker opens the full chart, and one with no data says why", () => {
  const p = read("jh-ticker-pop.js"); new Function(p);
  assert.match(p, /'\/chart\.html\?symbol=' \+ encodeURIComponent\(t\.s\)/); assert.match(p, /There is no chart to open: this ticker has no data in JustHodl/); assert.match(p, /names\.json/);
});
test("the barometer page loads the chart window and the pictures before itself", () => {
  const h = read("barometers.html"), at = (f) => h.indexOf('src="/' + f); for (const f of ["jh-watch-rail.js", "jh-ticker-pop.js", "jh-watch-views.js", "jh-watch-edge.js"]) assert.ok(at(f) > 0 && at(f) < at("jh-barometers.js"), f);
  new Function(read("jh-watch-views.js"));
});
