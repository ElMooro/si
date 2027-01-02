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
test("forty-four tools categories, each with its own colour and icon, and every link is a real page and section", () => {
  assert.deepStrictEqual(T.cats.map((c) => c.id), ["t-proven", "t-risk", "t-timing", "t-picks", "t-score", "t-alloc", "t-turns", "t-earn", "t-onoff", "t-regime", "t-decide", "t-launch", "t-buy", "t-alarm", "t-compare", "t-hot", "t-maps", "t-screen", "t-journal", "t-curves", "t-qend", "t-shar", "t-auct", "t-fedbuy", "t-qe", "t-repo", "t-money", "t-famous", "t-ways", "t-signs", "t-orders", "t-lead", "t-boom", "t-fallen", "t-cycle", "t-hide", "t-season", "t-crypto", "t-x", "t-khalid", "t-assist", "t-model", "t-code", "t-yt"]);
  assert.strictEqual(new Set(T.cats.map((c) => c.rgb)).size, 44);
  assert.strictEqual(new Set(T.cats.map((c) => c.icon)).size, 44);
  for (const c of T.cats) {
    assert.ok(c.links.length >= (c.id === "t-assist" ? 4 : c.id === "t-yt" ? 3 : 6), c.id + " has its pages");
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

test("his AI icons sit right underneath Chart (2026-12-27), also over an order he made before that day; one he drags later stays", () => {
  const ids = ["go", "home", "heatmaps"].concat(T.cats.map((c) => c.id)), d = T.firstOrder(ids), at = d.indexOf("home");
  assert.deepStrictEqual(d.slice(at, at + 7), ["home", "t-khalid", "t-assist", "t-model", "t-code", "t-yt", "heatmaps"]); assert.strictEqual(d[0], "go"); assert.strictEqual(d[1], "t-launch"); assert.strictEqual(d[2], "t-buy"); assert.strictEqual(d.length, ids.length); assert.strictEqual(new Set(d).size, ids.length);
  const mine = ["go", "heatmaps", "home", "t-risk", "t-buy", "t-famous", "t-model", "t-assist"], old = T.clean({ order: mine, ts: Date.UTC(2026, 11, 26) });
  const now = T.order(d, old.order), i = now.indexOf("home"); assert.deepStrictEqual(now.slice(i, i + 6), ["home", "t-khalid", "t-assist", "t-model", "t-code", "t-yt"]); assert.deepStrictEqual(now.slice(0, 3), ["go", "t-launch", "heatmaps"]); assert.ok(now.indexOf("t-risk") > i && now.indexOf("t-buy") > now.indexOf("t-risk"), "the rest of his order stays");
  const later = T.clean({ order: ["t-model", "go", "home"], ts: Date.UTC(2026, 11, 28) }); assert.strictEqual(T.order(d, later.order)[0], "t-model");
});

test("the Khalid engine (2027-01-02: \"put its icon below the chart icon\") sits right under Chart, also in an order he saved before it existed, and opens his best setup at once", () => {
  const d = T.firstOrder(["go", "home", "heatmaps"].concat(T.cats.map((c) => c.id))), ts = Date.UTC(2027, 0, 1);
  const now = T.order(d, T.clean({ order: d.filter((x) => x !== "t-khalid"), ts }).order); assert.strictEqual(now[now.indexOf("home") + 1], "t-khalid");
  const mine = T.order(d, T.clean({ order: ["home", "go", "t-risk"], ts }).order); assert.strictEqual(mine[1], "t-khalid");
  assert.strictEqual(T.byId("t-khalid").open, "/khalid.html#bases"); assert.match(read("khalid.html"), /id="bases"/);
  assert.notStrictEqual(T.svg("khalid"), T.svg("turn"));
});

test("the YouTube transcripts icon (2026-12-28: \"right below the ai icon\") follows the AI icons in an order saved before it was there, stays where he drags it, and opens its place at once", () => {
  const d = T.firstOrder(["go", "home", "heatmaps"].concat(T.cats.map((c) => c.id))), was = d.filter((x) => x !== "t-yt"), ts = Date.UTC(2026, 11, 28, 1, 0);
  const now = T.order(d, T.clean({ order: was, ts }).order); assert.strictEqual(now[now.indexOf("t-code") + 1], "t-yt");
  const moved = T.order(d, T.clean({ order: ["t-assist", "t-model", "t-code", "go", "home"], ts }).order); assert.deepStrictEqual(moved.slice(0, 4), ["t-assist", "t-model", "t-code", "t-yt"]);
  assert.strictEqual(T.order(d, T.clean({ order: ["t-yt", "go", "home"], ts: Date.UTC(2026, 11, 29) }).order)[0], "t-yt");
  assert.strictEqual(T.byId("t-yt").open, "/brain.html#yt-box"); assert.match(read("brain.html"), /id="yt-box"/);
  assert.match(read("desktop/src/renderer/shell.js"), /if \(place\) \{ closeQuick\(\); jh\.open\(\{ type: 'page', href: place \}/); assert.match(read("jh-nav-drawer.js"), /if \(c\.open\) dd\.href = c\.open/);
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
