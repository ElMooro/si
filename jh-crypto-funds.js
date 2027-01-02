/* jh-crypto-funds.js 1.0.0 - crypto-funds.html: data/crypto-funds.json, written once a day by justhodl-crypto-markets. Khalid, 2026-12-31 21:14 UTC: "The next big gap i think my system need
   coverage on is crypto tool. My system barely have any crypto tool". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg, big = K.big, num = K.num;
  var N = { BTC: "Bitcoin", ETH: "Ether", SOL: "Solana" };
  function mm(v) { return v == null ? "–" : v === 0 ? "$0" : big(v * 1e6); }
  function fl(v) { return v == null ? "<span class='mut'>–</span>" : "<span class='" + (v > 0 ? "up" : v < 0 ? "dn" : "mut") + "'>" + (v > 0 ? "+" : "") + mm(v) + "</span>"; }
  function read(j) {
    var b = j.coins.BTC, e = j.coins.ETH, c = j.companies, s = c.rows.filter(function (r) { return r.t === "MSTR"; })[0];
    return "<b>US Bitcoin funds " + (b.m < 0 ? "lost" : "took in") + " " + mm(Math.abs(b.m)) + " in a month and " + ((b.m < 0) === (b.y < 0) ? "" : b.y < 0 ? "lost " : "took in ") + mm(Math.abs(b.y)) + " in a year.</b><ul>" +
      "<li><b>This week:</b> " + (b.w > 0 ? "money came back in, " : "money went out, ") + mm(Math.abs(b.w)) + ".</li>" + (e ? "<li><b>Ether funds:</b> " + (e.m < 0 ? "−" : "+") + mm(Math.abs(e.m)) + " in a month.</li>" : "") +
      "<li><b>Companies:</b> " + c.under + " of the " + c.with_cost + " that say what they paid are under water" + (s && s.gain != null ? "; Strategy, the largest, is at " + pct(s.gain, 0, true) + " on " + num(s.held) + " Bitcoin" : "") + ".</li></ul>";
  }
  function mount(win) {
    return K.page(win, "/data/crypto-funds.json", "data-cfu-ready", function (j, $) {
      $("x-read").innerHTML = read(j); var b = j.coins.BTC, e = j.coins.ETH || {}, c = j.companies, q, fresh = function (id) { q = $(id).cloneNode(false); $(id).replaceWith(q); return q; };
      $("x-tiles").innerHTML = K.tiles([["Bitcoin funds, a week", fl(b.w), "last day " + mm(b.d1)], ["Bitcoin funds, a year", fl(b.y), ""], ["Bitcoin funds hold", big(b.aum), "in " + b.funds.length + " funds"], ["Ether funds, a month", fl(e.m), "hold " + big(e.aum)], ["Companies' Bitcoin", num(c.coins.BTC.held), pct(c.coins.BTC.share / 100, 1) + " of all coins"], ["Companies under water", c.under + " of " + c.with_cost, "that report a price paid"]]);
      var coin = "BTC", view = "cum";
      function flow() { var x = j.coins[coin]; if (view === "cum") K.line($("x-flow"), { series: [{ id: "cum", name: "Money in since launch", color: coin === "BTC" ? K.COL.btc : K.COL.eth, d: x.series.cum.d, v: x.series.cum.v, fill: 1 }], ranges: ["3M", "1Y", "All"], zero: true, year: true, fmt: mm }); else bars($("x-flow"), x.series.week); }
      function bars(el, s) {
        var W = Math.max(320, el.clientWidth || 900), H = W < 560 ? 250 : 320, L = 60, R = 10, T = 10, B = 24, n = Math.min(s.v.length, W < 560 ? 60 : 157), v = s.v.slice(-n), d = s.d.slice(-n), hi = Math.max(0, Math.max.apply(null, v)), lo = Math.min(0, Math.min.apply(null, v)), Y = function (x) { return T + (H - T - B) * (hi - x) / (hi - lo); }, bw = (W - L - R) / n;
        var o = "<svg viewBox='0 0 " + W + " " + H + "' role='img' aria-label='Money in and out by week'>", st = Math.pow(10, Math.floor(Math.log((hi - lo) / 4) / Math.LN10)); st = [1, 2, 5, 10].map(function (k) { return k * st; }).filter(function (k) { return k >= (hi - lo) / 7; })[0]; for (var g = Math.ceil(lo / st) * st; g <= hi; g += st) o += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(g) + "' y2='" + Y(g) + "' stroke='" + (g ? "#1a1e26" : "#3a4150") + "'/><text x='" + (L - 6) + "' y='" + (Y(g) + 4) + "' text-anchor='end'>" + mm(g) + "</text>";
        v.forEach(function (x, i) { o += "<rect x='" + (L + i * bw + .5).toFixed(1) + "' width='" + Math.max(1.5, bw - 1.5).toFixed(1) + "' y='" + Math.min(Y(x), Y(0)).toFixed(1) + "' height='" + Math.max(1, Math.abs(Y(x) - Y(0))).toFixed(1) + "' fill='" + (x < 0 ? K.COL.red : K.COL.spy) + "' data-tip='Week of " + K.dt(d[i]) + ": " + (x > 0 ? "+" : "") + mm(x) + "'/>"; });
        var yr = ""; d.forEach(function (x, i) { var m = x.slice(0, 7); if (/-(01|07)$/.test(m) && m !== yr) { yr = m; o += "<text x='" + (L + i * bw).toFixed(1) + "' y='" + (H - 6) + "'>" + K.MON[+m.slice(5) - 1] + " " + m.slice(0, 4) + "</text>"; } }); el.innerHTML = "<div class='jc-ch'>" + o + "</svg></div>";
      }
      K.pick($("x-view"), [["cum", "Since launch"], ["week", "Week by week"]], "cum", function (v) { view = v; flow(); });
      K.pick($("x-coin"), Object.keys(j.coins).map(function (k) { return [k, N[k]]; }), "BTC", function (k) {
        coin = k; flow(); K.table(fresh("x-funds"), [{ k: "n", h: "Fund", l: 1, f: function (r) { return "<b>" + esc(r.t) + "</b> <small>" + esc(r.n) + "</small>"; } }, { k: "aum", h: "Holds", s: function (r) { return r.aum; }, f: function (r) { return big(r.aum); } }].concat([["d1", "Last day"], ["w", "Week"], ["m", "Month"], ["q", "3 months"], ["y", "Year"], ["all", "Since launch"]].map(function (x) { return { k: x[0], h: x[1], s: function (r) { return r[x[0]]; }, f: function (r) { return fl(r[x[0]]); } }; })).concat([{ k: "gap", h: "Price against<br>its coins", tip: "Over zero: the share costs more than the coins behind it", s: function (r) { return r.gap; }, f: function (r) { return r.gap == null ? "<span class='mut'>–</span>" : pct(r.gap / 100, 2, true); } }]), j.coins[k].funds, { sort: "aum", id: "x-funds-t" });
        $("x-test-r").innerHTML = K.tested(j.coins[k].tests); K.tests(fresh("x-test"), j.coins[k].tests, "30", { id: "x-test-t" });
      });
      $("x-comp-r").innerHTML = "<b>" + c.n + " companies hold " + num(c.coins.BTC.held) + " Bitcoin, " + pct(c.coins.BTC.share / 100, 1) + " of all there will ever be in circulation today.</b> When their shares fall under the worth of their coins they can't raise money to buy more, and some may have to sell.".replace("all there will ever be in circulation today", "all coins there are");
      K.pick($("x-cf"), [["", "All"], ["BTC", "Bitcoin"], ["ETH", "Ether"], ["SOL", "Solana"], ["under", "Under water"]], "", function (k) {
        var r = c.rows.filter(function (x) { return !k || x.coin === k || (k === "under" && x.gain != null && x.gain < 0); });
        K.table(fresh("x-comp"), [{ k: "n", h: "Company", l: 1, f: function (x) { return "<b>" + esc(x.t) + "</b> <small>" + esc(x.n || "") + (x.c ? ", " + esc(x.c) : "") + "</small>"; } }, { k: "c", h: "Coin", l: 1, f: function (x) { return esc(x.coin); } }, { k: "h", h: "Coins", s: function (x) { return x.held; }, f: function (x) { return num(x.held); } }, { k: "u", h: "Worth", s: function (x) { return x.usd; }, f: function (x) { return big(x.usd); } }, { k: "a", h: "Paid for<br>each coin", s: function (x) { return x.avg; }, f: function (x) { return x.avg ? K.price(x.avg) : "<span class='mut'>not said</span>"; } }, { k: "g", h: "Gain or loss", s: function (x) { return x.gain; }, f: function (x) { return x.gain == null ? "<span class='mut'>–</span>" : sg(x.gain, 0); } }, { k: "s", h: "Share of<br>all coins", s: function (x) { return x.share; }, f: function (x) { return x.share == null ? "–" : pct(x.share / 100, 2); } }], r, { sort: "u", limit: 30, id: "x-comp-t" });
      });
      var F = j.futures || {}; K.table($("x-fut"), [{ k: "n", h: "Futures", l: 1, f: function (k) { return N[k.toUpperCase()]; } }, { k: "d", h: "Counted", f: function (k) { return K.dt(F[k].date); } }, { k: "a", h: "Big funds,<br>net", tip: "Asset managers: longs less shorts, contracts", f: function (k) { return num(F[k].managers); } }, { k: "b", h: "Higher than on", tip: "Of the weeks of the last three years", f: function (k) { return F[k].managers_rank == null ? "–" : F[k].managers_rank + " of 100 weeks"; } }, { k: "c", h: "Hedge funds,<br>net", f: function (k) { return num(F[k].funds); } }, { k: "e", h: "Higher than on", f: function (k) { return F[k].funds_rank == null ? "–" : F[k].funds_rank + " of 100 weeks"; } }], Object.keys(F), { id: "x-fut-t" });
    });
  }
  var api = { mount: mount, read: read, mm: mm };
  if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHCryptoFunds = api;
})(typeof window !== "undefined" ? window : globalThis);
