// Khalid, 2027-01-02: his best setup, first section of the Khalid engine's page (jh-khalid-bases.js).
const test = require("node:test");
const assert = require("node:assert");
const K = require("../jh-khalid-bases.js");

const row = (o) => Object.assign({ t: "AAA", n: "Made Up Inc", k: "stock", st: "held", open: true, by: [], why: "" }, o);

test("a name is a buy setup only while the Copp switch is open for it", () => {
  assert.match(K.act(row({})), /Buy setup: retest held/);
  const shut = K.act(row({ open: false, by: ["spx", "dxy"], why: "Watch, not a buy: the S&P 500's Copp is falling since Oct 16, 2026." }));
  assert.match(shut, /Watch/); assert.match(shut, /shut by: S&amp;P 500, dollar/); assert.match(shut, /falling since Oct 16, 2026/); assert.doesNotMatch(shut, /Buy/);
  for (const k of ["index", "commodity", "currency", "coin"]) assert.doesNotMatch(K.act(row({ k })), /Buy/, k);
  for (const st of ["base", "testing", "off", "failed"]) assert.doesNotMatch(K.act(row({ st, fail: "2026-10" })), /Buy/, st);
});

test("a double bottom shows its two lows, a finished one before a forming one, and blank is not none", () => {
  const done = { s: "done", a: ["2025-04-30", 32.1], b: ["2025-12-31", 33.32], top: 37.72, day: "2026-02-28" }, form = { s: "forming", a: ["2026-08-14", 9.1], b: ["2026-11-06", 9.3], top: 11.2, day: null };
  const both = K.cell(row({ dbw: Object.assign({}, form), dbm: Object.assign({}, done) }), "dbl");
  assert.match(both, /Done Feb 2026/); assert.match(both, /monthly: Apr 2025 at 32\.1<br>and Dec 2025 at 33\.32/);
  const f = K.cell(row({ dbw: Object.assign({}, form) }), "dbl"); assert.match(f, /Forming/); assert.match(f, /Aug 14, 2026 at 9\.1/); assert.match(f, /needs a close over 11\.2/);
  assert.match(K.cell(row({}), "dbl"), /none/);
  assert.match(K.cell(row({ signs: 4, of: 7, dbm: Object.assign({}, done) }), "signs"), /4<\/b> of 7<small class=.kb-up.[^>]*Two lows[^>]*>double bottom</); assert.match(K.cell(row({ signs: 4, of: 7, dbw: Object.assign({}, form) }), "signs"), /double bottom forming/);
  assert.match(K.cell(row({ cap: null }), "cap"), /\u2013/); assert.match(K.cell(row({ k: "currency", bo: "2026-03", force: 2.7, vol: null }), "bo"), /no volume figure/);
});

test("the little chart keeps the price on top of the range and draws no mark over it", () => {
  const s = K.spark({ m: "2019-01", c: [70, 80, 100, 90, 95, 150, 130, 105, 120], v: [10, 9, 8, 9, 10, 99, 30, 20, 25], b0: 0, b1: 4, lo: 70, bo: 5 });
  assert.ok(s.indexOf("class='kb-r'") < s.indexOf("class='kb-p'") && s.indexOf("class='kb-t'") < s.indexOf("class='kb-p'") && s.endsWith("class='kb-p' d='" + s.split("class='kb-p' d='")[1]));
  assert.strictEqual((s.match(/kb-v on/g) || []).length, 1); assert.doesNotMatch(s, /<text|<circle|NaN/);
});
