"use strict";
const test = require("node:test"), assert = require("node:assert/strict"), fs = require("node:fs"), path = require("node:path"), vm = require("node:vm");
const read = f => fs.readFileSync(path.join(__dirname, "..", f), "utf8");
const win = { Intl, Date }; win.window = win; vm.runInNewContext(read("jh-us-session.js"), win);
const at = s => win.jhUsSession(Date.parse(s)).state;
test("New York's clock in winter and in summer", () => {
  assert.equal(at("2026-12-22T14:29:00Z"), "pre"); assert.equal(at("2026-12-22T14:30:00Z"), "open"); assert.equal(at("2026-12-22T20:59:00Z"), "open");
  assert.equal(at("2026-12-22T21:00:00Z"), "post"); assert.equal(at("2026-12-22T22:45:00Z"), "post"); assert.equal(at("2026-12-23T01:30:00Z"), "closed");
  assert.equal(at("2026-07-01T13:30:00Z"), "open"); assert.equal(at("2026-07-01T20:00:00Z"), "post"); assert.equal(at("2026-12-26T16:00:00Z"), "closed");
});
test("days off and 1 PM closes", () => {
  assert.equal(at("2026-12-25T16:00:00Z"), "closed"); assert.equal(win.jhUsSession(Date.parse("2026-12-25T16:00:00Z")).why, "Christmas Day");
  assert.equal(at("2026-12-24T17:59:00Z"), "open"); assert.equal(at("2026-12-24T18:00:00Z"), "post"); assert.equal(at("2027-01-01T16:00:00Z"), "closed");
  // the exchange's own 2026 and 2027 calendar
  for (const d of ["2026-01-19", "2026-02-16", "2026-04-03", "2026-05-25", "2026-06-19", "2026-07-03", "2026-09-07", "2026-11-26", "2027-01-18", "2027-02-15", "2027-03-26", "2027-05-31", "2027-06-18", "2027-07-05", "2027-09-06", "2027-11-25", "2027-12-24"]) assert.equal(at(d + "T16:00:00Z"), "closed", d);
  assert.equal(at("2027-12-31T16:00:00Z"), "open"); assert.equal(at("2026-11-27T18:30:00Z"), "post");
});
test("the chart's details, the watchlist, the second chart and the quote labels all read this one clock", () => {
  for (const f of ["jh-tv-details.js", "jh-tv-watchlist.js", "chart-pro.html", "freshness.js"]) assert.match(read(f), /jhUsSession/, f);
  assert.doesNotMatch(read("chart-pro.html"), /getUTCHours\(\) - 4/);
});
test("the chart's details load where the page has no such clock yet, and ask for it once", () => {
  const added = [], mk = () => ({}), doc = { querySelector: () => null, createElement: mk, head: { appendChild: e => added.push(e.src) }, addEventListener() {}, querySelectorAll: () => [] };
  const w = { document: doc, Intl, Date, setTimeout() {}, addEventListener() {}, localStorage: { getItem: () => null } }; w.window = w;
  vm.runInNewContext(read("jh-tv-details.js"), w); assert.deepEqual(added.filter(s => /jh-us-session/.test(s)).length, 1);
});
