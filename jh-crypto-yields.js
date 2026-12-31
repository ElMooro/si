/* jh-crypto-yields.js 1.0.0 - crypto-yields.html: data/crypto-yields.json, written once a day by justhodl-crypto-markets. Khalid, 2026-12-31 21:14 UTC: "The next big gap i think my system need
   coverage on is crypto tool. My system barely have any crypto tool". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg, big = K.big, num = K.num;
  function p2(v) { return v == null ? "<span class='mut'>–</span>" : v.toFixed(v >= 10 ? 1 : 2) + "%"; }
  function nice(s) { return String(s || "").replace(/-/g, " ").replace(/\b[a-z]/g, function (c) { return c.toUpperCase(); }).replace(/ V(\d)/g, " v$1"); }
  function read(j) {
    var less = j.avg < j.bill, h = j.hacks;
    return "<b>Dollars lent out in crypto earn " + j.avg.toFixed(1) + "% a year; Treasury bills pay " + j.bill.toFixed(1) + "%" + (less ? ", with far less risk" : "") + ".</b><ul><li><b>So:</b> " + (less ? "the extra risk is not being paid for right now." : "the extra " + (j.avg - j.bill).toFixed(1) + " points is what you get for the risk below.") + "</li><li><b>Stolen in a year:</b> " + big(h.year) + " in " + h.count + " hacks, of which " + big(h.year_back) + " came back.</li><li><b>No insurance:</b> money in these services isn't covered by any government scheme.</li></ul>";
  }
  function mount(win) {
    return K.page(win, "/data/crypto-yields.json", "data-cyi-ready", function (j, $) {
      $("x-read").innerHTML = read(j); var h = j.hacks, st = j.staking.filter(function (r) { return /^(STETH|JITOSOL)$/i.test(r.s); });
      $("x-tiles").innerHTML = K.tiles([["Dollars lent out", j.avg.toFixed(1) + "%", "a year, by size"], ["Treasury bills", j.bill.toFixed(1) + "%", "a year"]].concat(st.map(function (r) { return [r.s.toUpperCase() === "STETH" ? "Staked Ether" : "Staked Solana", p2(r.m), "a year, in the coin"]; })).concat([["Stolen in a year", big(h.year - h.year_back), "after what came back"], ["Hacks in a year", num(h.count), ""]]));
      $("x-usd-r").innerHTML = "<b>" + j.n + " places pay on dollars.</b> Anything far above the average is paying you for a risk: a new service, a coin given away as a bonus, or a riskier dollar.";
      var bill = { p: "Treasury bills", s: "US dollars", c: "", m: j.bill, apy: j.bill, base: j.bill, _c: "bench" };
      var cols = [{ k: "p", h: "Service", l: 1, f: function (r) { return esc(nice(r.p)) + (r.note ? " <small>" + esc(r.note) + "</small>" : ""); } }, { k: "s", h: "Coin", l: 1, f: function (r) { return esc(r.s); } }, { k: "c", h: "Network", l: 1, f: function (r) { return "<span class='mut'>" + esc(r.c) + "</span>"; } }, { k: "m", h: "30-day<br>average", s: function (r) { return r.m; }, f: function (r) { return p2(r.m); } }, { k: "a", h: "Today", s: function (r) { return r.apy; }, f: function (r) { return p2(r.apy); } }, { k: "b", h: "Earned", tip: "From borrowers or the network", s: function (r) { return r.base; }, f: function (r) { return p2(r.base); } }, { k: "x", h: "Bonus", tip: "Paid in a coin the service hands out; it can stop", s: function (r) { return r.extra; }, f: function (r) { return p2(r.extra); } }, { k: "t", h: "Money in it", s: function (r) { return r.tvl; }, f: function (r) { return r.tvl ? big(r.tvl) : ""; } }];
      K.table($("x-usd"), cols, j.dollars, { top: [bill], sort: "m", limit: 30, id: "x-usd-t" }); K.table($("x-stake"), cols, j.staking, { sort: "t", limit: 20, id: "x-stake-t" });
      $("x-years").innerHTML = K.bars(Object.keys(h.years).reverse().map(function (y) { var v = h.years[y]; return [y + (y === j.as_of.slice(0, 4) && j.as_of.slice(5) < "12-30" ? " so far" : ""), v[0] - v[2], v[1] + " hacks, " + big(v[0]) + " taken, " + big(v[2]) + " came back"]; }), function (v) { return big(v); }, { color: K.COL.red }) + "<p class='jc-note'>Bars leave out what came back. Point at a year for all of it.</p>";
      $("x-how").innerHTML = K.bars(h.how.slice(0, 10).map(function (r) { return [r[0], r[2], big(r[1]) + " taken"]; }), function (v) { return num(v) + " hacks"; }, { color: K.COL.pink });
      K.pick($("x-hv"), [["last", "Latest"], ["biggest", "Biggest ever"]], "last", function (k) { var q = $("x-hacks").cloneNode(false); $("x-hacks").replaceWith(q); K.table(q, [{ k: "n", h: "Who", l: 1, f: function (r) { return esc(r.n); } }, { k: "d", h: "When", s: function (r) { return r.d; }, f: function (r) { return K.dt(r.d); } }, { k: "u", h: "Taken", s: function (r) { return r.usd; }, f: function (r) { return big(r.usd); } }, { k: "b", h: "Came back", s: function (r) { return r.back; }, f: function (r) { return r.back ? big(r.back) : "<span class='mut'>–</span>"; } }, { k: "w", h: "How", l: 1, f: function (r) { return esc(r.how || "Not known"); } }, { k: "o", h: "Where", l: 1, f: function (r) { return "<span class='mut'>" + esc(r.on) + "</span>"; } }], h[k], { sort: k === "last" ? "d" : "u", limit: 25, id: "x-hacks-t" }); });
    });
  }
  var api = { mount: mount, read: read, nice: nice };
  if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHCryptoYields = api;
})(typeof window !== "undefined" ? window : globalThis);
