/* Post a chart to X (Khalid, 2026-12-24): the rules that keep a chart in, the caption, the picture's frame. Nothing here reaches X. */
const test = require("node:test"), assert = require("node:assert"), fs = require("node:fs"), path = require("node:path"), vm = require("node:vm");
const { execFileSync } = require("node:child_process");
const ROOT = path.join(__dirname, ".."), read = (f) => fs.readFileSync(path.join(ROOT, f), "utf8");
const SRC = read("jh-post-x.js");
const win = { location: { pathname: "/plumbing.html" }, setInterval() {}, matchMedia: () => ({ matches: false }) };
win.document = { readyState: "loading", addEventListener() {}, createElement: () => ({}), head: { appendChild() {} }, getElementById: () => null, querySelectorAll: () => [] };
vm.runInNewContext(read("jh-post-x-rules.js") + "\n" + SRC, { window: win, URL, setInterval() {}, clearInterval() {}, setTimeout, clearTimeout });
const P = win.JHPostX.pure, RULES = win.JHPostXRules, RIGHTS = { ids: { SP500: 1, BAMLH0A0HYM2: 1 }, fresh: true };
const lv = (id, r = RIGHTS, route) => P.judgeId(id, RULES, r, route).level;

test("prices from sources that only let him look never become a picture", () => {
  for (const id of ["NVDA", "SPY", "^GSPC", "NASDAQ:AAPL", "BTC-USD", "CRYPTOCAP:BTC", "ES=F", "BRK.B", "TVC:US10Y"]) assert.equal(lv(id), "stop", id);
});
test("Federal Reserve series pass only against a fresh list of the owned ones", () => {
  assert.equal(lv("fred:UNRATE"), "ok"); assert.equal(lv("FRED:SP500"), "stop"); assert.equal(lv("fred:bamlh0a0hym2"), "stop");
  assert.equal(lv("fred:UNRATE", null), "check"); assert.equal(lv("fred:UNRATE", { ids: {}, fresh: false }), "check");
  assert.match(P.judgeId("fred:UNRATE", RULES, RIGHTS).credit, /FRED, Federal Reserve Bank of St\. Louis \(UNRATE\)/);
});
test("a formula or a comparison is only as open as its closest part", () => {
  const J = (id) => P.worst(P.legs(id).map((x) => P.judgeId(x, RULES, RIGHTS)));
  assert.equal(J("FRED:M2SL/FRED:GDP").level, "ok"); assert.equal(J("FRED:M2SL/FRED:GDP").credits.length, 2);
  assert.equal(J("NVDA/SPY").level, "stop"); assert.equal(J("FRED:WALCL-NASDAQ:AAPL").level, "stop"); assert.equal(J("FRED:UNRATE*SPY").level, "stop");
  assert.equal(P.worst([]).level, "check");
});
test("a TradingView-style name is judged by the source the chart really reads", () => {
  assert.equal(lv("ECONOMICS:USUR", RIGHTS, () => "fred:UNRATE"), "ok"); assert.equal(lv("SP:SPX", RIGHTS, () => "fred:SP500"), "stop");
  assert.equal(lv("ECONOMICS:XX", RIGHTS, () => ""), "stop"); assert.equal(lv("ECONOMICS:XX", RIGHTS, () => { throw Error("x"); }), "stop");
});
test("a source nobody read the terms of asks him first, never passes by itself", () => {
  assert.equal(lv("lib:some-new-bank/a.b"), "check"); assert.equal(lv("newprov:abc"), "check");
  assert.equal(P.judgePage("a-page-made-tomorrow.html", "", RULES).level, "check"); assert.equal(P.judgePage("x.html", "no-such-part", RULES).level, "check");
});
test("pages: his own are private, closed data stops, open data names its source", () => {
  const lvl = (p) => P.judgePage(p, "", RULES).level;
  for (const p of ["portfolio-engine.html", "sharadar.html", "who-buys.html", "brain-check.html", "start-of-day.html"]) assert.equal(lvl(p), "private", p);
  for (const p of ["investor-styles.html", "movers.html"]) assert.equal(lvl(p), "stop", p);
  assert.equal(lvl("fed-buying.html"), "ok");
  for (const [p, r] of Object.entries(RULES.pages)) { assert.ok(["ok", "stop", "private", "check"].includes(r[0]), p); if (r[0] !== "private") assert.ok(String(r[1]).length > 2, p); }
});
test("an owned index in the words of an open page's chart stops it", () => {
  for (const t of ["Fed holdings and the S&P 500", "SPX", "VIX", "high-yield spread", "Nasdaq 100", "Case-Shiller"]) assert.ok(P.ownedIn(t).length, t);
  for (const t of ["Treasury holdings", "Net liquidity", "ten-year yield", "unemployment rate"]) assert.equal(P.ownedIn(t).length, 0, t);
});
test("an address, his name or a link into the system blocks the hand-off", () => {
  const me = ["someone@example.com", "someone", "Some One"];
  assert.ok(P.leaks("write someone.else@example.org", []).length); assert.ok(P.leaks("chart by Some One", me).length);
  assert.ok(P.leaks("see justhodl.ai/chart.html", []).length); assert.ok(P.leaks("https://a.b.workers.dev/x", []).length);
  assert.equal(P.leaks("Unemployment rate\n\nSource: FRED", me).length, 0);
});
test("the caption fits X, keeps its source, and goes to X's own post window", () => {
  assert.equal(P.xLength("abc"), 3); assert.equal(P.xLength("see https://fred.stlouisfed.org/series/UNRATE"), 27); assert.equal(P.xLength("日本"), 4);
  const c = P.captionOf("Unemployment rate ".repeat(40), ["FRED, Federal Reserve Bank of St. Louis (UNRATE)"]);
  assert.ok(P.xLength(c) <= 280); assert.match(c, /…\n\nSource: FRED/);
  const u = new URL(P.intentUrl("a & b #c $NVDA\nd")); assert.equal(u.host + u.pathname, "x.com/intent/tweet"); assert.equal(u.searchParams.get("text"), "a & b #c $NVDA\nd");
});
test("the picture's frame holds the whole chart", () => {
  assert.equal(P.frameOf(3000, 300, 1600).H, 800);
  for (const [w, h] of [[2000, 900], [1200, 1200], [900, 3000], [3000, 300]]) {
    const F = P.frameOf(w, h, 1600); assert.ok(F.H >= 800 && F.H <= 2000);
    assert.ok(F.x >= F.side - 1 && F.y >= F.head - 1 && F.y + h * F.k <= F.H - F.foot + 1 && F.x + w * F.k <= F.W - F.side + 1, w + "x" + h);
  }
});
test("a chart's title carries its page's name when it needs one", () => {
  assert.equal(P.fullTitle("Treasury auctions", "As a warning"), "Treasury auctions: as a warning");
  assert.equal(P.fullTitle("Fed Treasury buying", "What the Fed owns, over time"), "Fed Treasury buying: what the Fed owns, over time");
  assert.equal(P.fullTitle("Treasury auctions", "Every Treasury auctions day"), "Every Treasury auctions day"); assert.equal(P.fullTitle("", "S"), "S"); assert.equal(P.fullTitle("Unemployment", ""), "Unemployment");
});
test("TradingView and coin names", () => {
  assert.equal(P.tvSymbol("^GSPC"), "SP:SPX"); assert.equal(P.tvSymbol("NVDA"), "NVDA"); assert.equal(P.tvSymbol("BTC-USD"), "BTCUSD"); assert.equal(P.tvSymbol("lib:a/b"), "");
  assert.equal(P.coinOf("BTC-USD"), "btc"); assert.equal(P.coinOf("NVDA"), "");
});
test("it never posts: no X API, no X key, no X script anywhere in it", () => {
  for (const f of ["jh-post-x.js", "jh-x-desk.js", "x-desk.html"]) { const s = read(f); assert.doesNotMatch(s, /api\.(?:x|twitter)\.com|platform\.(?:x|twitter)\.com|bearer|oauth/i, f); }
  assert.doesNotMatch(read("config/csp-policy.json"), /twitter|\/\/x\.com|twimg/);
  assert.equal((SRC.match(/w\.fetch\(/g) || []).length, 1); assert.match(SRC, /w\.fetch\(BUCKET_DOC\)/);
});
test("it is on every page and on the chart, and the rules are the ones the builder makes", () => {
  assert.match(read("jh-nav-drawer.js"), /\/jh-post-x\.js\?v=/); assert.match(read("jh-chart-ai-desk.js"), /\/jh-post-x\.js\?v=/); assert.match(SRC, /\/jh-post-x-rules\.js\?v=/);
  execFileSync("python3", [path.join(ROOT, "scripts/build_x_post_rules.py"), "--check"], { cwd: ROOT, stdio: "pipe" });
});
test("on a phone nothing of the side panel lies over the Post button", () => {
  assert.match(read("jh-theme.css"), /\.jhr-wrap\{position:static;pointer-events:auto\}\s*\.jhr-tab,\.jhr-close\{display:none\}/);
});

/* Khalid, 2027-01-01 00:04 UTC: "I should have the option to post charts directly on x and chat about them. I dont see that feature" */
test("his view goes first, the chart's name and source under it", () => {
  assert.equal(P.textOf(" Jobs are slowing. ", "US unemployment\nSource: FRED"), "Jobs are slowing.\n\nUS unemployment\nSource: FRED"); assert.equal(P.textOf("", "a"), "a"); assert.equal(P.textOf("b", ""), "b");
});
test("a stock's words carry its ticker and name TradingView as the picture's owner", () => {
  assert.equal(P.wordsFor("NVDA", true), "$NVDA\nChart: TradingView"); assert.equal(P.wordsFor("BRK-B", true), "$BRK.B\nChart: TradingView"); assert.equal(P.wordsFor("BTC-USD", true), "$BTC\nChart: TradingView");
  assert.equal(P.wordsFor("NASDAQ:AAPL", false), "$AAPL"); assert.equal(P.wordsFor("lib:a/b.C", true), "Chart: TradingView");
});
test("the list of his posts keeps only what it knows: no outside page, no address that is not a post on X", () => {
  const r = JSON.parse(JSON.stringify(P.cleanPosts({ ts: 9, me: "khalid_x", items: [{ id: 1, at: 5, x: "hi", p: "//evil.example", u: "https://x.com/a/status/123456789" }, { at: 4, x: "b", p: "/chart.html#s=fred%3AUNRATE", u: "https://evil.example/x" }, { x: "no day" }, null] })));
  assert.equal(r.items.length, 2); assert.equal(r.items[0].p, ""); assert.equal(r.items[0].u, "https://x.com/a/status/123456789"); assert.equal(r.items[1].u, ""); assert.equal(r.items[1].p, "/chart.html#s=fred%3AUNRATE"); assert.equal(r.me, "khalid_x");
  assert.equal(P.cleanPosts({ items: Array.from({ length: 90 }, (_, i) => ({ at: i + 1, x: "x" })) }).items.length, 60); assert.equal(P.cleanPosts(null).items.length, 0);
});
test("the button is named and always in sight: on the chart's ticker line, else in the page's corner, never in the bar that hides", () => {
  assert.match(SRC, /<span>Post to X<\/span>/); assert.match(SRC, /querySelectorAll\("\.jhfu-u"\)/); assert.doesNotMatch(SRC, /getElementById\("tfbar"\)/); assert.match(read("jh-fred-ui.js"), /jhfu-u/);
  assert.match(read("jh-nav-drawer.js"), /xposts: "jh_xposts"/); assert.match(read("jh-tool-cats.js"), /id: "t-x", label: "Post to X"[^\n]*top: true/);
});
test("a coin's free price line goes out under the coin's name, not its address", () => {
  assert.equal(P.coinName("lib:coinmetrics/btc.PriceUSD"), "Bitcoin price in US dollars"); assert.equal(P.coinName("lib:coinmetrics/zec.PriceUSD"), "ZEC price in US dollars"); assert.equal(P.coinName("NVDA"), "");
  assert.match(SRC, /getEntriesByType\("navigation"\)/);
});
