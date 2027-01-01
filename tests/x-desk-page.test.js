/* The X page (x-desk.html, Khalid 2026-12-24): what he types becomes the right X address, and his list stays his. */
const test = require("node:test"), assert = require("node:assert"), fs = require("node:fs"), path = require("node:path"), vm = require("node:vm");
const ROOT = path.join(__dirname, ".."), read = (f) => fs.readFileSync(path.join(ROOT, f), "utf8");
const win = {}; vm.runInNewContext(read("jh-x-desk.js"), { window: win }); const P = win.JHXDesk.pure, J = (x) => JSON.parse(JSON.stringify(x));
test("accounts, lists and searches are read from what he types or pastes", () => {
  assert.deepEqual(J(P.parse("@federalreserve")), { k: "a", v: "federalreserve" });
  assert.deepEqual(J(P.parse("https://x.com/ecb/status/123?s=20")), { k: "a", v: "ecb" });
  assert.deepEqual(J(P.parse("twitter.com/ecb")), { k: "a", v: "ecb" });
  assert.deepEqual(J(P.parse("https://x.com/i/lists/1234567")), { k: "l", v: "1234567" });
  assert.deepEqual(J(P.parse("https://x.com/search?q=%24NVDA&src=typed_query")), { k: "s", v: "$NVDA" });
  assert.deepEqual(J(P.parse("repo market")), { k: "s", v: "repo market" });
  for (const bad of ["", "https://example.com/a", "https://x.com/home", "https://x.com/i/bookmarks", "x".repeat(400)]) assert.equal(P.parse(bad), null, bad);
});
test("tickers get their $ and words stay words", () => {
  assert.equal(P.subject("NVDA"), "$NVDA"); assert.equal(P.subject("$nvda"), "$NVDA"); assert.equal(P.subject("BRK.B"), "$BRK.B"); assert.equal(P.subject("repo"), "repo"); assert.equal(P.subject("gold miners"), "gold miners");
});
test("every address it opens is on x.com", () => {
  const all = P.SUBJECTS.map((s) => P.searchUrl(s[1])).concat(P.OFFICIAL.map((o) => P.urlOf({ k: "a", v: o[0] })), P.urlOf({ k: "l", v: "123" }), P.urlOf({ k: "s", v: "javascript:alert(1)" }));
  for (const u of all) { const x = new URL(u); assert.equal(x.origin, "https://x.com"); }
  assert.equal(P.SUBJECTS[0][0], "S&P 500"); assert.equal(new URL(P.searchUrl("$NVDA")).searchParams.get("f"), "live"); assert.equal(new URL(P.searchUrl("$NVDA", false)).searchParams.get("f"), null);
});
test("a long list of accounts is asked in pieces that X accepts", () => {
  const n = Array.from({ length: 40 }, (_, i) => "account_number" + i), s = P.fromMine(n, "$NVDA");
  assert.equal(s.length, 3); for (const q of s) { assert.ok(q.length < 500, q.length); assert.match(q, /^\(from:.*\) \(\$NVDA\) -filter:replies$/); }
  assert.equal(P.fromMine([], "").length, 0);
});
test("a stored list is cleaned: no doubles, nothing that is not an account, list or search", () => {
  const r = P.cleanRec({ ts: 5, items: [{ k: "a", v: "ecb" }, { k: "a", v: "ECB" }, { k: "a", v: "<img>" }, { k: "l", v: "x" }, { k: "z", v: "a" }, null, { k: "s", v: "repo" }] });
  assert.deepEqual(J(r.items.map((x) => x.v)), ["ecb", "repo"]); assert.equal(r.ts, 5); assert.equal(P.cleanRec(null).items.length, 0);
});
test("the page loads nothing of X, is found in the menu and GO, and his list goes only to his account", () => {
  const h = read("x-desk.html"); assert.doesNotMatch(h, /<iframe|(?:src|href)="https?:\/\/(?:x|twitter|platform)\./);
  assert.match(read("desktop/registry.json"), /page:\/x-desk\.html\|/); assert.match(read("jh-chart-bbgo.js"), /id: "XDESK"[^\n]*x-desk\.html/); assert.match(read("jh-nav-drawer.js"), /xdesk: "jh_xdesk"/);
});

test("a post he sent is found again: by its link when he gave it, else by its first words under his name", () => {
  assert.equal(P.firstWords("\n Jobs \"are\" slowing https://a.b now\nmore"), "Jobs are slowing now"); assert.ok(P.firstWords("word ".repeat(50)).length <= 60);
  assert.equal(new URL(P.postUrl({ x: "Jobs are slowing" }, "khalid_x")).searchParams.get("q"), 'from:khalid_x "Jobs are slowing"'); assert.equal(P.postUrl({ x: "a", u: "https://x.com/a/status/1234567" }, "b"), "https://x.com/a/status/1234567");
  assert.equal(P.nameOf("@khalid_x"), "khalid_x"); assert.equal(P.nameOf("https://x.com/khalid_x"), "khalid_x"); assert.equal(P.nameOf("two words"), "");
  assert.deepEqual(J(P.statusOf("https://twitter.com/Ab_1/status/1234567890?s=20")), { me: "Ab_1", u: "https://x.com/Ab_1/status/1234567890" }); assert.equal(P.statusOf("https://x.com.evil.example/a/status/12345"), null);
});
test("every ready chart may be posted: open data only, on pages that are there", () => {
  const w = {}; new Function("window", read("jh-post-x-rules.js"))(w); const R = w.JHPostXRules;
  for (const [n, h] of P.READY) { const m = /^\/([\w-]+\.html)\?post=1(?:#s=(.+))?$/.exec(h); assert.ok(m, n); assert.ok(fs.existsSync(path.join(ROOT, m[1])), h); if (m[2]) assert.match(m[2], /^(fred:|lib:coinmetrics\/)/, n); else assert.equal((R.pages[m[1]] || [])[0], "ok", h); }
});
