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

test("a wide screen keeps its layout: only the two looks at the corner buttons are planned", () => {
  assert.deepEqual(page(1280, 2000).heard, ["timer", "timer"]);
});
test("a phone page that fits is not touched, one that does not is worked on", () => {
  const ok = page(412, 412); assert.equal(ok.win.jhPhoneFit.fit(ok.win.document), 0); assert.ok(!ok.heard.includes("read the page"));
  const wide = page(412, 929); assert.ok(wide.win.jhPhoneFit.tooWide(wide.win.document)); assert.ok(wide.win.jhPhoneFit.fit(wide.win.document) > 0); assert.ok(wide.heard.includes("read the page"));
});
test("the sidebar every page loads brings it", () => {
  const s = fs.readFileSync(path.join(root, "sidebar.js"), "utf8");
  assert.match(s, /__jhPhoneFitHook\)return;\s*window\.__jhPhoneFitHook=true;/); assert.match(s, /\/jh-phone-fit\.js/);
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
test("a corner button moves above a button the page keeps in that corner", () => {
  const p = page(1280, 1280), win = p.win, H = 900; win.innerWidth = 1280; win.innerHeight = H;
  const mk = (id, w, h, right, bottom) => { const e = { id, bottom, style: { setProperty(k, v) { if (k === "bottom") e.bottom = parseFloat(v); } }, getBoundingClientRect() { return { right: 1280 - right, left: 1280 - right - w, width: w, height: h, bottom: H - e.bottom, top: H - e.bottom - h }; } }; return e; };
  const fab = mk("jhpai-fab", 137, 36, 16, 16), own = mk("refresh", 140, 40, 20, 20);
  win.document.getElementById = id => (id === "jhpai-fab" ? fab : null); win.document.querySelectorAll = () => [own];
  win.getComputedStyle = () => ({ position: "fixed", visibility: "visible", opacity: "1", display: "block", pointerEvents: "auto" });
  assert.equal(win.jhPhoneFit.corner(win.document), 1); assert.equal(fab.bottom, 68); assert.equal(own.bottom, 20);
  assert.equal(win.jhPhoneFit.corner(win.document), 0);
});
test("wide desktop tables slide in their own box: the page itself fits a 1440 screen", () => {
  const h = f => fs.readFileSync(path.join(root, f), "utf8");
  assert.match(h("stock-buying.html"), /<div id="board" style="overflow:auto;max-height:86vh"><table>/); assert.doesNotMatch(h("stock-buying.html"), /querySelector\('table'\)\.before/);
  assert.match(h("fundamental-census.html"), /\.cols>\*\{min-width:0\}/);
  for (const f of ["top-signals.html", "bottom-signals.html"]) assert.match(h(f), /<div style="overflow-x:auto"><table><thead>/);
});
