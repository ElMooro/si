/* jh-crypto-exchanges.js 1.0.1 - crypto-exchanges.html: data/crypto-exchanges.json, written once a day by justhodl-crypto-radar. Khalid, 2026-12-31 22:52 UTC: "Add all the popular crypto tools and all the
   crypto data from all the top crypto paltforms that my system dont have". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg, big = K.big, num = K.num;
  function coins(v) { return v == null ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "up" : v < 0 ? "dn" : "mut") + "'>" + (v > 0 ? "+" : v < 0 ? "−" : "") + num(Math.abs(v)) + "</span>"; }
  function read(j) {
    var n = j.now, o = j.rows.filter(function (r) { return r.btc_m != null && r.btc > 5000 && r.btc_m < -.05 * r.btc; });
    return "<b>" + num(n.n) + " exchanges hold " + num(n.btc) + " Bitcoin, " + num(Math.abs(n.btc_m)) + (n.btc_m > 0 ? " more" : " fewer") + " than a month ago.</b><ul><li><b>A year:</b> " + coins(n.btc_y) + " Bitcoin (" + pct(n.btc_yp, 0, true) + "). Part of it can be wallets they only now publish.</li><li><b>Cash on the side:</b> " + big(n.st) + " in stablecoins, " + pct(n.st_yp, 0, true) + " in a year and " + (n.st_m < 0 ? "−" : "+") + big(Math.abs(n.st_m)) + " in a month. " + (n.st_m < 0 ? "Less money waits to buy." : "More money waits to buy.") + "</li><li><b>Signs of a run:</b> " + (o.length ? o.map(function (r) { return esc(r.id) + " lost " + pct(-r.btc_m / (r.btc - r.btc_m), 0) + " of its Bitcoin in a month"; }).join("; ") + "." : "none. No large exchange lost over 5% of its Bitcoin in a month.") + "</li></ul>";
  }
  /* the other count, from the blockchain (crypto-transfers.json): said beside this one, because the two can point opposite ways */
  function second(n, t) {
    var v = ((((t || {}).coins || {}).BTC || {}).series || {}).net30, x = v && v.v.length ? v.v[v.v.length - 1] : null;
    if (x == null || n.btc_m == null) return "";
    return "<li><b>A second count" + ((x > 0) === (n.btc_m > 0) ? " agrees:" : " says the opposite:") + "</b> wallets watched on the blockchain " + (x > 0 ? "took in " : "lost ") + num(Math.abs(Math.round(x))) + " Bitcoin over 30 days (<a href='/crypto-miners.html#s-flow'>transfers</a>). It knows other wallets than the exchanges publish" + ((x > 0) === (n.btc_m > 0) ? "." : ", so don't lean on either one alone.") + "</li>";
  }
  function mount(win) {
    return K.page(win, "/data/crypto-exchanges.json", "data-cex-ready", function (j, $) {
      var n = j.now, s = j.series; $("x-read").innerHTML = read(j);
      K.get(win, "/data/crypto-transfers.json").then(function (t) { var u = $("x-read").querySelector("ul"); if (u) u.insertAdjacentHTML("beforeend", second(n, t)); }).catch(function () {});
      $("x-tiles").innerHTML = K.tiles([["Bitcoin on exchanges", num(n.btc), coins(n.btc_m) + " in a month"], ["Part of all Bitcoin", num(100 * n.btc / 20.1e6, 1) + "%", ""], ["Ether on exchanges", num(n.eth), ""], ["Stablecoins on exchanges", big(n.st), sg(n.st_yp, 0) + " in a year"]]);
      var V = { btc: ["Bitcoin", function (v) { return big(v, false); }], eth: ["Ether", function (v) { return big(v, false); }], st: ["Stablecoins", function (v) { return big(v); }] };
      K.pick($("x-v"), Object.keys(V).map(function (k) { return [k, V[k][0]]; }), "btc", function (k) { K.line($("x-chart"), { series: [{ id: k, name: V[k][0] + " on exchanges", color: k === "btc" ? K.COL.btc : k === "eth" ? K.COL.eth : K.COL.rule, d: s[k].d, v: s[k].v }], year: true, fmt: V[k][1] }); });
      K.table($("x-rows"), [{ k: "id", h: "Exchange", l: 1, f: function (r) { return "<b>" + esc(r.id) + "</b>"; } }, { k: "u", h: "Everything<br>held", s: function (r) { return r.usd; }, f: function (r) { return big(r.usd); } }, { k: "b", h: "Bitcoin", s: function (r) { return r.btc; }, f: function (r) { return num(r.btc); } }, { k: "bm", h: "A month", s: function (r) { return r.btc_m; }, f: function (r) { return coins(r.btc_m); } }, { k: "by", h: "A year", s: function (r) { return r.btc_y; }, f: function (r) { return coins(r.btc_y); } }, { k: "e", h: "Ether", s: function (r) { return r.eth; }, f: function (r) { return num(r.eth); } }, { k: "s", h: "Stablecoins", s: function (r) { return r.st; }, f: function (r) { return big(r.st); } }, { k: "sm", h: "A month", s: function (r) { return r.st_m; }, f: function (r) { return r.st_m == null ? "–" : "<span class='" + (r.st_m < 0 ? "dn" : "up") + "'>" + (r.st_m < 0 ? "−" : "+") + big(Math.abs(r.st_m)) + "</span>"; } }], j.rows, { sort: "u", limit: 20, id: "x-rows-t" });
      if (j.spot.length) K.table($("x-spot"), [{ k: "id", h: "Exchange", l: 1, f: function (r) { return "<b>" + esc(r.id) + "</b>"; } }, { k: "v", h: "Volume,<br>24 hours", s: function (r) { return r.vol; }, f: function (r) { return big(r.vol); } }, { k: "t", h: "Trust,<br>of 10", s: function (r) { return r.trust; }, f: function (r) { return r.trust == null ? "–" : r.trust < 7 ? "<span class='dn'>" + r.trust + "</span>" : r.trust; } }, { k: "y", h: "Since", s: function (r) { return -(r.year || 3000); }, f: function (r) { return r.year || "–"; } }, { k: "l", h: "Based in", l: 1, f: function (r) { return esc(r.land || "not said"); } }], j.spot, { sort: "v", limit: 15, id: "x-spot-t" }); else $("x-spot").innerHTML = "<p class='jc-note'>Not read today.</p>";
      if (j.der.length) K.table($("x-der"), [{ k: "id", h: "Exchange", l: 1, f: function (r) { return "<b>" + esc(r.id) + "</b>"; } }, { k: "o", h: "Open bets", s: function (r) { return r.oi; }, f: function (r) { return big(r.oi); } }, { k: "v", h: "Volume,<br>24 hours", s: function (r) { return r.vol; }, f: function (r) { return big(r.vol); } }, { k: "x", h: "Volume /<br>open bets", s: function (r) { return r.vol / r.oi; }, f: function (r) { return r.oi ? num(r.vol / r.oi, 1) + "x" : "–"; } }], j.der, { sort: "o", limit: 15, id: "x-der-t" }); else $("x-der").innerHTML = "<p class='jc-note'>Not read today.</p>";
      $("x-test-r").innerHTML = K.tested(j.tests); K.tests($("x-test"), j.tests, "90", { id: "x-test-t" });
    });
  }
  var api = { mount: mount, read: read, second: second };
  if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHCryptoExchanges = api;
})(typeof window !== "undefined" ? window : globalThis);
