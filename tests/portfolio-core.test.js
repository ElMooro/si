// The Portfolio page and the daily engine must run the very same math (Khalid, 2026-12-22 04:12 UTC: "build an engine called portfolio").
const test = require("node:test"), assert = require("node:assert"), fs = require("fs"), path = require("path");
const root = path.join(__dirname, "..");
test("the page's math file and the engine's are the same bytes", () => {
  assert.ok(fs.readFileSync(path.join(root, "jh-portfolio-core.js")).equals(fs.readFileSync(path.join(root, "aws/lambdas/justhodl-portfolio/source/jh-portfolio-core.js"))));
});
test("the math file reads nothing, sends nothing and keeps no clock", () => {
  const s = fs.readFileSync(path.join(root, "jh-portfolio-core.js"), "utf8");
  for (const w of ["fetch(", "XMLHttpRequest", "localStorage", "Date.now", "Math.random", "require(", "document."]) assert.ok(!s.includes(w), w);
});
