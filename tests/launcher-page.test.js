// launcher.html and jh-launcher.js, on made-up documents small enough to check by hand (Khalid, 2027-01-01: "Build that one page", "put in an icon
// for it under go icon ... make aure this one only have the biggest features").
const test = require("node:test"), assert = require("node:assert"), fs = require("node:fs"), path = require("node:path");
const root = path.join(__dirname, ".."), read = (p) => fs.readFileSync(path.join(root, p), "utf8");
const L = require("../jh-launcher.js"), T = require("../jh-tool-cats.js");

test("twelve cards and no more, each opens a page of the site and has an icon, a line and a picture", () => {
  assert.strictEqual(L.cards.length, 12);
  for (const k of ["id", "name", "href"]) assert.strictEqual(new Set(L.cards.map((c) => c[k])).size, 12, k);
  for (const c of L.cards) {
    assert.ok(fs.existsSync(path.join(root, c.href.replace(/^\//, "").split(/[?#]/)[0])), c.href);
    assert.ok(c.own ? L.own[c.own] && c.rgb : T.byId(c.cat), c.id + " has an icon and a color");
    assert.strictEqual(typeof L.say[c.id], "function"); assert.strictEqual(typeof L.draw[c.id], "function"); assert.ok(c.doc);
  }
});

test("the icon stands first under GO and one press opens the page; the page has what the script looks for", () => {
  const c = T.byId("t-launch"); assert.strictEqual(c.open, "/launcher.html");
  const order = T.firstOrder(["go", "home"].concat(T.cats.map((x) => x.id))); assert.deepStrictEqual(order.slice(0, 3), ["go", "t-launch", "t-buy"]);
  assert.deepStrictEqual(c.links.slice(1).map((l) => l[0]), L.cards.map((k) => k.href.split("?")[0]), "the icon's list names the same tools");
  const html = read("launcher.html"); assert.match(html, /id="lz-grid"/); assert.match(html, /\/jh-tool-cats\.js"><\/script>\s*<script src="\/jh-launcher\.js"/); assert.match(html, /jh-reskin-skip/); assert.match(html, /#jh-engine-data\{display:none\}/, "nothing under the cards"); assert.doesNotMatch(html, /\.lz time\{[^}]*position/, "the date stays in the text, off the peek"); assert.match(read("jh-launcher.js"), /jh-reskin-skip/);
});

test("the next big release: US, important, still to come, soonest first; traders' positions are left out", () => {
  const d = { cols: ["date", "time_utc", "country", "event", "importance"], rows: [["2027-01-05", "15:00", "US", "ISM Manufacturing PMI (Dec)", 3], ["2027-01-05", "15:00", "US", "ISM Manufacturing Prices (Dec)", 1], ["2027-01-04", "20:30", "US", "CFTC Gold Speculative net positions", 2], ["2027-01-04", "09:00", "DE", "CPI (Dec)", 3], ["2027-01-08", "13:30", "US", "Non Farm Payrolls (Dec)", 3]] };
  assert.deepStrictEqual(L.events([d]).map((e) => e.name), ["ISM Manufacturing PMI", "Non Farm Payrolls"]);
  assert.deepStrictEqual(L.events([d], Date.parse("2027-01-06T00:00:00Z")).map((e) => e.name), ["Non Farm Payrolls"]);
  assert.deepStrictEqual(["2027-01-04", "2027-01-08", "2027-01-10", "2027-01-01"].map(L.monday), ["2027-01-04", "2027-01-04", "2027-01-04", "2026-12-28"]);
});

test("the words under a name say what the document says", () => {
  assert.strictEqual(L.say.risk({ as_of: "2026-12-31", call: { state: "off", since: "2026-11-20", on: 7, of: 22 } })[0], "Off since Nov 20, 7 of 22 metrics on");
  assert.strictEqual(L.say.best({ market: { action: "wait" }, picks: [{ t: "A" }, { t: "B" }] })[0], "Don't buy yet, 2 names ready");
  assert.strictEqual(L.say.best({ market: { action: "buy" }, picks: [{ t: "A" }, { t: "B" }] })[0], "A, B");
  assert.strictEqual(L.say.map({ breadth: { mcap_weighted_chg: -0.87, advancers: 58, decliners: 440 }, as_of_session: "2026-12-31" }).join("|"), "−0.87%, 58 up, 440 down|2026-12-31");
  assert.strictEqual(L.say.repo({ rate: 4.2, spike: true, d: "2026-12-30" })[0], "SOFR 4.20%, a spike");
  assert.strictEqual(L.say.flows({ flows: { as_of: "2026-12-31", etfs: { w: { in: [{ t: "SPYM", flow: 2468128593 }], out: [{ t: "SOXX", flow: -905000000 }] } } } })[0], "SPYM +$2.5B, SOXX −$905M");
  assert.strictEqual(L.say.screen({ tiles: [{ t: "A", m3: 1 }, { t: "B", m3: 9 }, { t: "C", m3: null }], as_of_session: "2026-12-31" })[0], "3-month leaders: B, A");
});

test("boxes fill the card, each as large as its size says", () => {
  const b = L.squares([6, 6, 4, 3, 2, 2, 1].map((s) => ({ s, o: s })), 0, 0, 60, 40), area = (x) => x.w * x.h;
  assert.strictEqual(b.length, 7); assert.ok(Math.abs(b.reduce((s, x) => s + area(x), 0) - 2400) < 0.01);
  b.forEach((x) => { assert.ok(Math.abs(area(x) - x.o * 100) < 0.01); assert.ok(x.x >= -1e-9 && x.y >= -1e-9 && x.x + x.w <= 60.001 && x.y + x.h <= 40.001); });
});

test("the compared lines start together at 0, the S&P 500 first", () => {
  const l = L.lines({ benchmark: { spark: [100, 110] }, picks: [{ t: "X", spark: [10, 20] }, { t: "Y", spark: [10, 9] }, { t: "Z", spark: [10, 12] }, { t: "short", spark: [1] }] });
  assert.deepStrictEqual(l.map((x) => x.t), ["S&P 500", "X", "Y"]); assert.deepStrictEqual(l.map((x) => Math.round(x.last)), [10, 100, -10]);
});
