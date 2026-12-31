/* jh-crypto-stocks.js 1.0.0 - crypto-stocks.html: data/crypto-stocks.json, written once a day by justhodl-crypto-radar. Khalid, 2026-12-31 22:52 UTC: "Add all the popular crypto tools and all the
   crypto data from all the top crypto paltforms that my system dont have". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg, big = K.big, num = K.num;
  function read(j) {
    var b = j.ref[1], a = j.record.filter(function (r) { return r.id === "All 26" || r.id === "All"; })[0], c = j.record.filter(function (r) { return r.id === "Bitcoin"; })[0], s = j.record.filter(function (r) { return r.id === "S&P 500"; })[0], t = j.rows[0];
    return "<b>" + j.beat + " of " + j.with_y + " crypto stocks beat Bitcoin over a year, which " + (b.y < 0 ? "fell " : "rose ") + pct(Math.abs(b.y), 0) + ".</b><ul><li><b>Best and worst:</b> " + esc(t.n) + " " + pct(t.y, 0, true) + ", " + (function () { var w = j.rows.filter(function (r) { return r.y != null; }); w = w[w.length - 1]; return esc(w.n) + " " + pct(w.y, 0, true); })() + ".</li>" +
      (a && a.late != null ? "<li><b>All of them, equal money:</b> " + (a.early != null ? pct(a.early, 0, true) + " a year to 2022, " : "") + pct(a.late, 0, true) + " a year since 2023; Bitcoin " + (c.early != null ? pct(c.early, 0, true) + " and " : "") + pct(c.late, 0, true) + ".</li><li><b>The price of it:</b> they fell " + pct(-a.worst, 0) + " at worst, Bitcoin " + pct(-c.worst, 0) + ", the S&P 500 " + pct(-s.worst, 0) + ".</li>" : "") + "</ul>";
  }
  var COL = { "Bitcoin": K.COL.btc, "S&P 500": K.COL.spy, "Miners": K.COL.gold, "Strategy": K.COL.pink };
  function nm(k) { return k === "Holders of coins" ? "Strategy" : k; }
  function mount(win) {
    return K.page(win, "/data/crypto-stocks.json", "data-cst2-ready", function (j, $) {
      $("x-read").innerHTML = read(j); var b = j.ref[1], s = j.ref[0], kinds = [];
      j.rows.forEach(function (r) { if (kinds.indexOf(r.kind) < 0) kinds.push(r.kind); });
      function mid(k) { var v = j.rows.filter(function (r) { return r.kind === k && r.y != null; }).map(function (r) { return r.y; }).sort(function (x, y) { return x - y; }); return v.length ? v[Math.floor((v.length - 1) / 2)] : null; }
      $("x-tiles").innerHTML = K.tiles([["S&P 500, a year", sg(s.y, 0), ""], ["Bitcoin, a year", sg(b.y, 0), ""]].concat(kinds.map(function (k) { return [k === "Miner" ? "Miners" : k === "Holds coins" ? "Coin holders" : k === "Payments" ? "Payment firms" : "Exchanges and brokers", mid(k) == null ? "–" : sg(mid(k), 0), "middle stock, a year"]; })));
      function rows(k) {
        var q = $("x-rows").cloneNode(false); $("x-rows").replaceWith(q);
        K.table(q, [{ k: "id", h: "Stock", l: 1, f: function (r) { return "<b>" + esc(r.id) + "</b> <small>" + esc(r.n) + (r.kind ? ", " + r.kind.toLowerCase() : "") + "</small>"; } }].concat([["d", "A day", 1], ["m", "A month", 0], ["q", "A quarter", 0], ["y", "A year", 0], ["y3", "Three<br>years", 0]].map(function (c) { return { k: c[0], h: c[1], s: function (r) { return r[c[0]]; }, f: function (r) { return r[c[0]] == null ? "<span class='mut'>–</span>" : sg(r[c[0]], c[2]); } }; })).concat([{ k: "vs", h: "Year against<br>Bitcoin", s: function (r) { return r.vs; }, f: function (r) { return r.id === "BTC" ? "" : r.vs == null ? "–" : sg(r.vs, 0); } }, { k: "fall", h: "Under its<br>3-year high", s: function (r) { return r.fall; }, f: function (r) { return r.fall == null ? "–" : pct(r.fall, 0, true); } }, { k: "beta", h: "Swing with<br>Bitcoin", s: function (r) { return r.beta; }, f: function (r) { return r.id === "BTC" ? "" : r.beta == null ? "–" : num(r.beta, 1) + "x"; } }]), j.rows.filter(function (r) { return !k || r.kind === k; }), { top: j.ref, sort: "y", limit: 40, id: "x-rows-t" });
      }
      K.pick($("x-k"), [["", "All " + j.count]].concat(kinds.map(function (k) { return [k, k === "Miner" ? "Miners" : k === "Holds coins" ? "Coin holders" : k === "Payments" ? "Payment firms" : "Exchanges and brokers"]; })), "", rows);
      var ks = ["S&P 500", "Bitcoin"].concat(Object.keys(j.curves).filter(function (k) { return k !== "S&P 500" && k !== "Bitcoin"; }));
      K.line($("x-chart"), { series: ks.filter(function (k) { return j.curves[k]; }).map(function (k) { return { id: k, name: nm(k), color: COL[nm(k)] || K.COL.green, d: j.curves[k].d, v: j.curves[k].v }; }), log: true, fall: true, fmt: function (v) { return "$" + (v >= 100 ? num(v) : v.toFixed(2)); } });
      var ys = Object.keys(j.years.Bitcoin).filter(function (y) { return j.years.Bitcoin[y] != null; });
      $("x-years").innerHTML = "<table class='jc-t'><thead><tr><th class='l'>Equal money in</th>" + ys.map(function (y) { return "<th>" + y + "</th>"; }).join("") + "</tr></thead><tbody>" + ks.map(function (k) { return "<tr><td class='l'><b>" + esc(nm(k)) + "</b></td>" + ys.map(function (y) { var v = j.years[k][y]; return "<td style='" + K.heat(v, 1.5) + "'>" + (v == null ? "–" : pct(v, 0, true)) + "</td>"; }).join("") + "</tr>"; }).join("") + "</tbody></table>";
      K.table($("x-rec"), [{ k: "id", h: "Equal money in", l: 1, f: function (r) { return "<b>" + esc(nm(r.id)) + "</b>"; } }, { k: "e", h: "A year,<br>2019 to 2022", f: function (r) { return r.early == null ? "–" : sg(r.early, 0); } }, { k: "l", h: "A year,<br>since 2023", f: function (r) { return r.late == null ? "–" : sg(r.late, 0); } }, { k: "w", h: "Worst fall", f: function (r) { return pct(r.worst, 0, true); } }], ks.map(function (k) { return j.record.filter(function (r) { return r.id === k; })[0]; }).filter(Boolean), { id: "x-rec-t" });
    });
  }
  var api = { mount: mount, read: read };
  if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHCryptoStocks = api;
})(typeof window !== "undefined" ? window : globalThis);
