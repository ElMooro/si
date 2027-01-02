/* jh-crypto-funding.js 1.0.0 - crypto-funding.html: data/crypto-funding-map.json, written once a day by justhodl-crypto-markets. Khalid, 2026-12-31 21:14 UTC: "The next big gap i think my system need
   coverage on is crypto tool. My system barely have any crypto tool". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg, big = K.big, num = K.num;
  var N = { BTC: "Bitcoin", ETH: "Ether", SOL: "Solana", XRP: "XRP", DOGE: "Dogecoin" }, C = { BTC: K.COL.btc, ETH: K.COL.eth, SOL: K.COL.rule, XRP: K.COL.spy, DOGE: K.COL.gold };
  function yr(v) { return v == null ? "–" : pct(v / 100, Math.abs(v) < 10 ? 1 : 0, true); }
  function read(j) {
    var b = j.now.BTC, w = b.v > 25 ? "The crowd is heavily long" : b.v < 0 ? "Sellers are paying: the crowd bets on a fall" : b.rank >= 90 ? "Buyers pay more than usual, though far from the extremes of 2021" : "Nobody is paying much, so bets are balanced";
    return "<b>" + w + ": staying long Bitcoin " + (b.v < 0 ? "pays " : "costs ") + yr(Math.abs(b.v)).replace("+", "") + " a year.</b><ul><li><b>Against its past:</b> higher than on " + b.rank + " of 100 days in two years; the average since 2020 is " + yr(b.avg) + ".</li><li><b>All coins together:</b> " + yr(j.total) + " a year. Sellers pay on " + j.count.neg + " of " + j.count.n + " coins, and buyers pay over 30% on " + j.count.hot + ".</li><li><b>Open bets:</b> " + big(j.oi) + " on eleven exchanges.</li></ul>";
  }
  function mount(win) {
    return K.page(win, "/data/crypto-funding-map.json", "data-cfg-ready", function (j, $) {
      $("x-read").innerHTML = read(j); var n = j.now, q, fresh = function (id) { q = $(id).cloneNode(false); $(id).replaceWith(q); return q; };
      $("x-tiles").innerHTML = K.tiles(["BTC", "ETH", "SOL"].filter(function (k) { return n[k]; }).map(function (k) { return [N[k] + ", to stay long", yr(n[k].v), "a year; average " + yr(n[k].avg)]; }).concat([["Open bets", big(j.oi), "eleven exchanges"], ["Sellers pay on", j.count.neg + " of " + j.count.n, "coins"], ["Buyers pay over 30% on", j.count.hot + " of " + j.count.n, "coins"]]));
      K.pick($("x-size"), [["40", "40 largest"], ["140", "All"]], "40", function (k) {
        var V = j.venues, h = "<table class='jc-heat' data-jh-own-order='1' data-jh-nosort='1' data-jhx-off='1'><thead><tr><th class='l'>Coin</th><th>Open bets</th><th>All</th>" + V.map(function (v) { return "<th>" + esc(v) + "</th>"; }).join("") + "</tr></thead><tbody>";
        j.rows.slice(0, +k).forEach(function (r) { h += "<tr><th class='l' data-tip='" + esc(r.n) + "'>" + esc(r.s) + "</th><td>" + big(r.oi) + "</td><td style='" + K.heat(r.fund, 40) + "'>" + yr(r.fund) + "</td>" + V.map(function (v) { var x = r.x[v]; return "<td style='" + K.heat(x, 40) + "'>" + (x == null ? "" : yr(x)) + "</td>"; }).join("") + "</tr>"; }); $("x-map").innerHTML = h + "</tbody></table>";
      });
      var B = function (rs) { return K.bars(rs.map(function (r) { return [r.s, r.fund, r.n + ": " + big(r.oi) + " of open bets"]; }), yr); }; $("x-dear").innerHTML = B(j.dear); $("x-paid").innerHTML = B(j.paid);
      K.table($("x-wide"), [{ k: "n", h: "Coin", l: 1, f: function (r) { return esc(r.s) + " <small>" + esc(r.n) + "</small>"; } }, { k: "g", h: "Gap, points<br>a year", s: function (r) { return r.gap; }, f: function (r) { return num(r.gap); } }, { k: "a", h: "Dearest", f: function (r) { return esc(r.hi) + " <small>" + yr(r.x[r.hi]) + "</small>"; } }, { k: "b", h: "Cheapest", f: function (r) { return esc(r.lo) + " <small>" + yr(r.x[r.lo]) + "</small>"; } }, { k: "o", h: "Open bets", s: function (r) { return r.oi; }, f: function (r) { return big(r.oi); } }], j.wide, { sort: "g", id: "x-wide-t" });
      K.pick($("x-coin"), Object.keys(n).map(function (k) { return [k, N[k]]; }), "BTC", function (k) { K.line($("x-hist"), { series: [{ id: k, name: N[k], color: C[k], d: j.series[k].d, v: j.series[k].v, diff: 1 }], zero: true, year: true, refs: [{ v: 25, name: "Crowded, 25%" }], fmt: function (v) { return Math.round(v) + "%"; } }); });
      var ys = {}; Object.keys(n).forEach(function (k) { Object.keys(n[k].years).forEach(function (y) { ys[y] = 1; }); }); ys = Object.keys(ys).sort().reverse();
      $("x-years").innerHTML = "<table class='jc-heat' data-jh-own-order='1' data-jh-nosort='1' data-jhx-off='1'><thead><tr><th class='l'>Average, a year</th>" + ys.map(function (y) { return "<th>" + y + "</th>"; }).join("") + "</tr></thead><tbody>" + Object.keys(n).map(function (k) { return "<tr><th class='l'>" + N[k] + "</th>" + ys.map(function (y) { var v = n[k].years[y]; return "<td style='" + K.heat(v, 40) + "'>" + (v == null ? "" : yr(v)) + "</td>"; }).join("") + "</tr>"; }).join("") + "</tbody></table>";
      var s = j.series; if (s.liq_long && s.liq_short) K.line($("x-liq"), { series: [{ id: "l", name: "Buyers forced out", short: "buyers", color: K.COL.red, d: s.liq_long.d, v: s.liq_long.v }, { id: "s", name: "Sellers forced out", short: "sellers", color: K.COL.spy, d: s.liq_short.d, v: s.liq_short.v }], ranges: ["3M", "All"], zero: true, fmt: function (v) { return big(v); } }); else $("x-liq").innerHTML = "<p class='jc-note'>No record today.</p>";
      $("x-test-r").innerHTML = K.tested(j.tests); K.tests($("x-test"), j.tests, "90", { id: "x-test-t" });
    });
  }
  var api = { mount: mount, read: read, yr: yr };
  if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHCryptoFunding = api;
})(typeof window !== "undefined" ? window : globalThis);
