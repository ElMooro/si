"use strict";
// A page wider than a phone's screen slides or shrinks as a whole. jh-phone-fit.js keeps the wide part in its own box.
const test = require("node:test"), assert = require("node:assert/strict"), fs = require("node:fs"), path = require("node:path"), vm = require("node:vm");
const root = path.join(__dirname, ".."), src = fs.readFileSync(path.join(root, "jh-phone-fit.js"), "utf8");

function page(W, SW) {
  const heard = [];
  const doc = { readyState: "complete", documentElement: { clientWidth: W, scrollWidth: SW }, body: { querySelectorAll() { heard.push("read the page"); return []; } }, querySelectorAll() { return []; }, createRange() { return { selectNodeContents() {}, getBoundingClientRect() { return { right: 0 }; } }; }, addEventListener() {} };
  const win = { document: doc, screen: { width: W }, innerWidth: W, scrollX: 0, addEventListener() {}, setTimeout(f, ms) { heard.push("timer"); return 1; }, getComputedStyle() { return {}; } };
  win.window = win; vm.runInNewContext(src, win); return { win, heard };
}

test("a wide screen is left alone: no timer, no reading of the page", () => {
  assert.deepEqual(page(1280, 2000).heard, []);
});
test("a phone page that fits is not touched, one that does not is worked on", () => {
  const ok = page(412, 412); assert.equal(ok.win.jhPhoneFit.fit(ok.win.document), 0); assert.ok(!ok.heard.includes("read the page"));
  const wide = page(412, 929); assert.ok(wide.win.jhPhoneFit.tooWide(wide.win.document)); assert.ok(wide.win.jhPhoneFit.fit(wide.win.document) > 0); assert.ok(wide.heard.includes("read the page"));
});
test("the sidebar every page loads brings it, on phones only", () => {
  const s = fs.readFileSync(path.join(root, "sidebar.js"), "utf8");
  assert.match(s, />720\)return;\s*window\.__jhPhoneFitHook=true;/); assert.match(s, /\/jh-phone-fit\.js/);
});
test("corner buttons do not share a corner: search and ticker sit above Page explanation", () => {
  assert.match(fs.readFileSync(path.join(root, "cmdk.js"), "utf8"), /position:fixed;bottom:60px;right:16px/);
  assert.match(fs.readFileSync(path.join(root, "symbol-bar.js"), "utf8"), /#symbar-fab\{position:fixed;bottom:60px;right:70px/);
  assert.match(fs.readFileSync(path.join(root, "jh-page-ai.js"), "utf8"), /#jhpai-fab\{position:fixed;right:16px;bottom:16px/);
});
test("My portfolio says what it did when a ticker is typed again or left out", () => {
  const h = fs.readFileSync(path.join(root, "my-portfolio.html"), "utf8");
  assert.match(h, /had\.sh=sh/); assert.match(h, /Type a ticker first/); assert.match(h, /id="add-say" role="status"/);
});
