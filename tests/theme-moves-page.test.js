// Khalid, 2026-12-30: "when i click on any theme on this map it should show me the stocks and etfs affected the most either positively or
// negatively ... 1D, 1w, 1 M , 1 Quarter and yoy", "add a section for hottest stocks ... from hottest themes and also vice versa", "also add
// inflows and outflows to that stock etfs". The panel over the map and the Hottest stocks section of /theme-heat.html (jh-theme-moves.js).
const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");
const root = path.join(__dirname, "..");
const read = (p) => fs.readFileSync(path.join(root, p), "utf8");
const TH = require("../jh-theme-heat.js");
const MV = require("../jh-theme-moves.js");

// made-up names and figures: only the drawing is tested
const none = [null, null, null, null, null];
const M = {
  as_of: "2026-12-29", at: { d: "2026-12-28", w: "2026-12-21", m: "2026-11-27", q: "2026-09-29", y: "2025-12-26" },
  bench: { name: "S&P 500", t: "SPY", ch: [0.1, 0.5, 1.2, 3.4, 15.6], flow: [1e9, -2e9, 5e9, 9e9, 9e10], aum: 2e12 },
  flow_sessions: [1, 5, 20, 60, 252], flow_days: { FFA: ["2026-12-29", [1, 5, 20, 60, 252], "issuer"], FFB: ["2026-12-26", [0, 5, 20, 41, 0], "fmp"] },
  rows: {
    UPA: ["Up A <Co>", 1, 2, 30, 40, 50, 3e9, 10, null, [1e6, 2e6, 6e6, 4e6, 5e6], [-1e6, 1e6, -9e6, 1, 1], "Chasing", [-3, 4, -18, 0, 0]],
    UPB: ["Up B", -1, 2, 10, 40, 50, 1e9, 10, null, [1e6, 2e6, -4e6, 4e6, 5e6], none, null],
    DNA: ["Down A", 1, 2, -20, -40, 1500, 5e9, 10, null, none, none, null],
    DNB: ["Down B", 1, 2, -5, -40, null, 9e8, 10, "y", none, none, null],
    NEW: ["New one", 1, null, null, null, null, 9e9, 10, null, none, none, null],
    FFA: ["Fund A", 1, 2, 3, 4, 5, 1e9, 20, null, [1e6, 2e6, -3e7, 4e6, 5e6], null, null],
    FFB: ["Fund B", 1, 2, 9, 4, 5, 2e9, 20, null, [null, 2e6, 1e7, 4e6, null], null, null]
  },
  themes: { chips: { funds: ["FFA", "FFB"], stocks: ["NEW", "DNA", "UPA", "UPB", "DNB"], abroad: ["FFA", 12] }, gold: { funds: ["FFA"], stocks: [], abroad: null } }
};
const ui = (o) => Object.assign({ w: "m", basis: "price", big: false, all: false }, o);
const order = (html, xs) => xs.map((x) => html.indexOf("data-sym='" + x + "'"));
const inOrder = (a) => a.every((x, i) => x >= 0 && (!i || a[i - 1] < x));

test("a theme's winners and losers, biggest first, S&P 500 on top of each list", () => {
  const h = MV.panelHtml(M, { id: "chips" }, ui());
  const win = h.slice(h.indexOf("Biggest winners"), h.indexOf("Biggest losers")), lose = h.slice(h.indexOf("Biggest losers"), h.indexOf("Its funds"));
  assert.ok(inOrder([win.indexOf("class='bench'"), ...order(win, ["UPA", "UPB"])]) && !win.includes("DNA"));
  assert.ok(inOrder([lose.indexOf("class='bench'"), ...order(lose, ["DNA", "DNB"])]) && !lose.includes("UPA"));
  assert.ok(!win.includes("'NEW'") && !lose.includes("'NEW'"));                      // no figure for a month: in neither list
  const funds = h.slice(h.indexOf("Its funds"));
  assert.ok(inOrder([funds.indexOf("class='bench'"), ...order(funds, ["FFB", "FFA"])]));
  for (const w of ["1D", "1W", "1M", "1Q", "1Y"]) assert.ok(win.includes(">" + w), w);
  assert.ok(win.includes("+30.0%") && win.includes("+50.0%") && lose.includes("+1,500%"));
  assert.match(h, /Closes of Dec 29.* against Nov 27/);
  assert.match(h, /FFA also holds 12 shares that trade only abroad/);
  assert.ok(h.includes("Up A &lt;Co&gt;") && !h.includes("<Co>"));
});

test("another window ranks again, and a missing figure stays a dash", () => {
  const h = MV.panelHtml(M, { id: "chips" }, ui({ w: "y" }));
  const win = h.slice(h.indexOf("Biggest winners"), h.indexOf("Biggest losers"));
  assert.ok(inOrder(order(win, ["DNA", "UPA"])) && !win.includes("data-sym='DNB'"));
  assert.match(h, /None down over a year/);
  const all = MV.panelHtml(M, { id: "chips" }, ui({ w: "y", all: true }));
  assert.ok(all.lastIndexOf("data-sym='DNB'") > all.lastIndexOf("data-sym='UPB'") && all.includes("&ndash;"));
  assert.ok(!MV.panelHtml(M, { id: "chips" }, ui({ big: true })).includes("data-sym='UPB'"));   // $2B and up
});

test("money in and out: true for a fund, labelled readings for a stock, in dollars and against size", () => {
  const h = MV.panelHtml(M, { id: "chips" }, ui({ basis: "money" }));
  const inn = h.slice(h.indexOf("Most money coming in"), h.indexOf("Most money going out")), out = h.slice(h.indexOf("Most money going out"), h.indexOf("Its funds"));
  assert.ok(inn.includes("data-sym='UPA'") && inn.includes("+$6.0M<small>+0.20%") && out.includes("data-sym='UPB'") && !out.includes("data-sym='DNA'"));
  const f = h.slice(h.indexOf("Its funds"));
  assert.ok(inOrder(order(f, ["FFB", "FFA"])) && f.includes("\u2212$30.0M<small>\u22123.00%") && f.includes("est.") && f.includes("+$5.00B<small>+0.25%"));
  assert.match(h, /every buyer has a seller/);
  assert.match(h, /Pressure est\./);
  assert.ok(inn.includes("\u2212$9.0M<small>\u221218% of trading"));                       // an estimate is held against the dollars traded, never against the company
  assert.ok(inn.indexOf("Via funds 1M") < inn.indexOf(">1D"));                            // ranked by money: the money columns come first
  const g = MV.panelHtml(M, { id: "gold" }, ui());
  assert.ok(g.includes("no stocks") && g.includes("data-sym='FFA'") && !g.includes("Biggest winners"));
});

const hrow = (name, heat, themes) => [name, heat, 5, heat, heat, null, 1, 2, 3, 4, 5, 2e9, [1e6, 1e6, 1e6, 1e6, null], none, null, themes];
const H = {
  as_of: "2026-12-29", first_day: "2026-12-30", eligible: 2500, bench: M.bench, weights: { momentum: 0.5, attention: 1 / 6, inflows: 1 / 3 },
  rows: { AAA: hrow("Aaa", 99, []), BBB: hrow("Bbb", 95, ["chips"]), CCC: hrow("Ccc", 90, ["gold2", "chips"]) }, list: ["AAA", "BBB", "CCC"],
  by_theme: { chips: ["BBB", "CCC"], gold2: ["CCC"] },
  through: [{ id: "chips", n: 9, hot: 4, share: 44.4, median: 70, chg: 6, top: ["BBB", "CCC"], ahead: 9 }, { id: "gold2", n: 6, hot: 1, share: 16.7, median: 40, chg: -2, top: ["CCC"], ahead: -9 }],
  record: { hot20: { field: { verdict: "fails", late: { net_ann: 0.0906, base_ann: 0.0988, net_worst: -0.6311, base_worst: -0.2829 } }, spx: { verdict: "fails", late: { base_ann: 0.1358, base_worst: -0.2393 } } } }
};
const D = { themes: [{ id: "gold2", name: "Gold two", kind: "theme", heat: 88, state: "hot", ret: { "1m": 4 } }, { id: "chips", name: "Chips", kind: "theme", heat: 61, state: "warm", ret: { "1m": 2 } }, { id: "tech", name: "Tech", kind: "sector", heat: 50 }] };

test("hottest stocks run both ways, with what the test found", () => {
  const h = MV.hotHtml(H, D, ui(), TH.heatColor);
  const a = h.slice(h.indexOf("From the hottest themes"), h.indexOf("From the market's")), b = h.slice(h.indexOf("From the market's"), h.indexOf("Themes heating up")), c = h.slice(h.indexOf("Themes heating up"));
  assert.ok(inOrder([a.indexOf("class='bench'"), a.indexOf("Gold two"), a.indexOf(">Chips"), a.indexOf("data-sym='BBB'")]));
  assert.ok(inOrder([b.indexOf("class='bench'"), ...order(b, ["AAA", "BBB", "CCC"])]) && b.includes("no theme here") && b.includes("data-thm-open='gold2'"));
  assert.ok(c.includes("Its stocks are ahead of the theme") && c.includes("Its stocks lag the theme") && c.includes("4 of 9"));
  assert.match(h, /Hot is not a reason to buy/);
  assert.ok(h.includes("made 9.1% a year") && h.includes("made 9.9%") && h.includes("S&amp;P 500 13.6%") && h.includes("63.1%"));
  assert.match(h, /How a stock's heat is worked out/);
});

test("tile names stand whole and the colour key uses the tiles' own colours", () => {
  const doc = require("./fixtures/theme-heat/doc.json");
  for (const [w, h, floor] of [[1360, 480, 1.2e9], [1000, 480, 1.2e9], [364, 680, 3e9], [334, 680, 3e9]]) {
    const html = TH.treemapHtml(doc.themes.filter((r) => r.kind === "theme"), { id: "themes", w, h, size: (r) => Math.max(r.aum || 0, floor), label: (r) => r.name, title: (r) => r.name });
    assert.strictEqual((html.match(/<b style='font-size/g) || []).length, (html.match(/class='th-cell'/g) || []).length, "every tile has its name at " + w);
  }
  const f = TH.fitLabel("Retail and consumer", 90, 60);
  assert.ok(f.lines === 2 && f.val && f.text === "Retail and consumer");
  assert.strictEqual(TH.fitLabel("Drones and modern warfare", 48, 40).text, "Drones");
  for (const r of doc.themes.filter((x) => x.kind === "theme")) assert.ok(TH.fitLabel(r.name, 43, 60), r.name + " has a name even in the narrowest tile");
  assert.ok(!/\.th-cell b\{[^}]*text-overflow:ellipsis/.test(read("theme-heat.html")));
  assert.match(read("jh-theme-heat.js"), /\.th-legend span[^]*heatColor\(0\)[^]*heatColor\(100\)/);
});

test("a press on a tile opens the panel and nothing the page had is gone", () => {
  const js = read("jh-theme-heat.js"), html = read("theme-heat.html");
  assert.match(js, /if \(map === "themes"\) \{ openTheme\(key\); if \(moves\) moves\.open\(key, ev\); else scrollTo\("s-theme"\); \}/);
  assert.ok(html.indexOf("/jh-theme-moves.js?v=") < html.indexOf("/jh-theme-heat.js?v="));
  for (const id of ["s-hot", "th-hot", "th-d-moves", "th-d-chart", "th-d-etfs", "th-d-stocks"]) assert.ok(html.includes('id="' + id + '"'), id);
  for (let n = 1; n <= 8; n++) assert.ok(html.includes('data-jh-sec="' + n + '"'), "section " + n + " keeps its number");
  assert.match(html, /\.thm-back\{position:fixed;inset:0;z-index:2147482000/);
  assert.match(read("jh-chart-bbgo.js"), /id: "THHOT"[^\n]*href: "\/theme-heat\.html#s-hot"/);
  assert.match(read("desktop/e2e/app.e2e.mjs"), /19h2-theme-press/);
});
