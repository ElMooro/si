// Khalid, 2026-12-19 15:22 UTC: "Put an icon for each tools category below go and other icosn also i should be able to drag and
// change icons location". jh-tool-cats.js (site) and desktop/src/shared/toolcats.js (Windows app) are one file in two places.
const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");

const root = path.join(__dirname, "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");
const T = require("../jh-tool-cats.js");

test("the site and the Windows app carry the same tools category file", () => {
  assert.strictEqual(read("jh-tool-cats.js"), read("desktop/src/shared/toolcats.js"));
});

const FOLDED = { pages: JSON.parse(read("config/folded-pages.json")).pages, parts: JSON.parse(read("config/folded-parts.json")).parts };
test("twenty tools categories, each with its own colour and icon, and every link is a real page and section", () => {
  assert.deepStrictEqual(T.cats.map((c) => c.id), ["t-proven", "t-risk", "t-timing", "t-picks", "t-score", "t-alloc", "t-turns", "t-earn", "t-regime", "t-decide", "t-buy", "t-curves", "t-qend", "t-shar", "t-auct", "t-fedbuy", "t-repo", "t-famous", "t-model", "t-assist"]);
  assert.strictEqual(new Set(T.cats.map((c) => c.rgb)).size, 20);
  assert.strictEqual(new Set(T.cats.map((c) => c.icon)).size, 20);
  for (const c of T.cats) {
    assert.ok(c.links.length >= (c.id === "t-assist" ? 4 : 6), c.id + " has its pages");
    assert.match(T.svg(c.icon), /^<svg class="ic /);
    for (const [href, title] of c.links) {
      const [there, hash] = href.replace(/^\//, "").split("#"), [file, part] = there.split("?part=");
      if (part) assert.ok(Object.entries(FOLDED.pages).some(([old, to]) => to === "/" + there && FOLDED.parts[old].id === part), href + " is a part of that page");
      assert.ok(fs.existsSync(path.join(root, file)), href + " exists");
      if (hash) assert.match(read(file), new RegExp('id="' + hash + '"'), href + " section exists");
      assert.ok(title && title.length < 70, title);
    }
  }
});

test("his order wins, icons he never moved keep their default neighbour, junk is dropped", () => {
  const d = ["go", "home", "heatmaps", "t-risk", "t-timing"];
  assert.deepStrictEqual(T.order(d, []), d);
  assert.deepStrictEqual(T.order(d, ["t-timing", "go"]), ["t-timing", "go", "home", "heatmaps", "t-risk"]);
  assert.deepStrictEqual(T.order(d, ["home", "gone", "home", "go"]), ["home", "heatmaps", "t-risk", "t-timing", "go"]);
  assert.deepStrictEqual(T.clean({ order: ["a", "a", "<b>", 3], ts: -4 }), { order: ["a"], ts: 0 });
});

test("the app's left bar and the site's side drawer both use it, and the order follows the account and the app", () => {
  const shell = read("desktop/src/renderer/shell.js"), html = read("desktop/src/renderer/shell.html");
  assert.match(html, /<script src="\.\.\/shared\/toolcats\.js"><\/script>\s*<script src="shell\.js">/);
  assert.match(shell, /TOOL_CATS\.forEach\(c => QUICK\.push/);
  assert.match(shell, /JHToolCats\.dragSort\(\$\('#side-scroll'\)/);
  assert.match(shell, /jh\.setIconOrder\(/);
  const main = read("desktop/src/main/main.js");
  assert.match(main, /ipcMain\.on\('ui:iconOrder'/);
  assert.match(main, /ipcMain\.handle\('page:setIconOrder'/);
  assert.match(read("desktop/src/preload/page.js"), /iconOrder: \(\) => ipcRenderer\.invoke\('page:iconOrder'\)/);
  const drawer = read("jh-nav-drawer.js");
  assert.match(drawer, /navicons: "jh_navicons"/);
  assert.match(drawer, /\/jh-tool-cats\.js\?v=/);
  assert.match(drawer, /t\.dragSort\(box, \{ item: "\.jhnav-tile"/);
});

test('no two coloured buttons share a colour, the app\'s fixed ones included', () => {
  const rd = (p) => require('node:fs').readFileSync(require('node:path').join(__dirname, '..', p), 'utf8');
  const fixed = [...rd('desktop/src/renderer/shell.css').matchAll(/^\.q-(?!item)[a-z]+ \{ --qc: ([\d,]+)/gm)].map((m) => m[1]);
  const cats = [...rd('jh-tool-cats.js').matchAll(/id: "t-[a-z]+", label: "[^"]+", icon: "[a-z]+", rgb: "([\d,]+)"/g)].map((m) => m[1]);
  const all = fixed.concat(cats);
  assert.ok(fixed.length >= 10 && cats.length >= 13, fixed.length + ' ' + cats.length);
  assert.equal(new Set(all).size, all.length, all.filter((x, i) => all.indexOf(x) !== i).join(' '));
});
