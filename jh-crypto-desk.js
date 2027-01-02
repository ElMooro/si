/* jh-crypto-desk.js 1.0.0 - crypto-desk.html, the crypto home page: data/crypto-desk.json from justhodl-crypto-desk. Khalid, 2026-12-31:
   "The next big gap i think my system need coverage on is crypto tool". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg;
  function read(j) {
    var v = j.vote || {}, s = j.sum || {}, d = j.dom || {}, b = (j.big || [])[0] || {};
    return "<b>" + (v.trend_in === 0 ? "None" : v.trend_in) + " of the " + v.trend_n + " trend rules " + (v.trend_in === 1 ? "is" : "are") + " in Bitcoin today, so the tested rules say " + (v.word === "in" ? "hold" : "stay out") + ".</b><ul>" +
      "<li><b>Bitcoin:</b> " + K.price(b.p) + ", " + pct(b.m1, 0, true) + " in a month and " + pct(b.y1, 0, true) + " in a year.</li>" +
      "<li><b>Other coins:</b> " + s.up1y + " of the " + s.top + " largest are up over a year. " + (j.season === "neither" ? "It is neither altseason nor Bitcoin season." : "It is " + esc(j.season) + ".") + "</li>" +
      (d.stable ? "<li><b>Waiting on the side:</b> stablecoins are " + d.stable.v.toFixed(1) + "% of all crypto, higher than on " + d.stable.rank + " of 100 days since 2017.</li>" : "") +
      (j.stress ? "<li><b>Miners:</b> they are giving up. That alone never proved a buy or a sell.</li>" : "") + "</ul>";
  }
  function toolsHtml(j) {
    var gs = [], by = {}; j.tools.forEach(function (t) { if (!by[t.g]) { by[t.g] = []; gs.push(t.g); } by[t.g].push(t); });
    return gs.map(function (g) { return "<h3>" + esc(g) + "</h3><div class='jc-tl'>" + by[g].map(function (t) { return "<a class='jc-tile' data-tool='" + esc(t.href) + "' href='" + esc(t.href) + "'><div class='k' style='color:#fff;font-weight:600;font-size:14px'>" + esc(t.n) + "</div><div class='x' style='color:#c9ced8;font-size:13px;margin:4px 0'>" + esc(t.now || "No reading today") + "</div><div class='x'>" + esc(t.what) + "</div></a>"; }).join("") + "</div>"; }).join("");
  }
  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); }; K.start(win);
    var st = d.createElement("style"); st.textContent = ".jc-tl{display:grid;grid-template-columns:repeat(auto-fill,minmax(270px,1fr));gap:8px}@media (max-width:640px){.jc-tl{grid-template-columns:minmax(0,1fr)}}"; d.head.appendChild(st);
    K.get(win, "/data/crypto-desk.json").then(function (j) {
      $("x-status").textContent = "Prices through " + K.dt(j.as_of) + " · built " + String(j.generated_at).slice(0, 16).replace("T", " ") + " UTC"; $("x-read").innerHTML = read(j);
      var b = j.big[0], e = j.big.filter(function (x) { return x.s === "ETH"; })[0] || {}, m = j.dom || {}, v = j.vote || {};
      $("x-tiles").innerHTML = K.tiles([["S&P 500", sg(j.spy.y1, 0), "in a year, " + pct(j.spy.m1, 1, true) + " in a month"], ["Bitcoin", K.price(b.p), sg(b.d7, 1) + " in a week", "/crypto-strategies.html"], ["Ether", K.price(e.p), sg(e.d7, 1) + " in a week"], ["Trend rules in", v.trend_in + " of " + v.trend_n, v.word === "in" ? "most say hold" : "most say stay out", "/crypto-strategies.html"], ["Bitcoin dominance", m.btc ? m.btc.v.toFixed(1) + "%" : "–", m.btc ? (m.btc.m > 0 ? "+" : "−") + Math.abs(m.btc.m).toFixed(1) + " points in a month" : "", "/crypto-dominance.html"], ["Stablecoin dominance", m.stable ? m.stable.v.toFixed(1) + "%" : "–", "dollars waiting", "/crypto-dominance.html"], ["Altseason index", m.alt ? Math.round(m.alt.v) + " of 100" : "–", "75 is altseason", "/crypto-dominance.html#s-alt"], ["Fear and greed", j.fg == null ? "–" : j.fg, "0 fear, 100 greed"]]);
      $("x-tools").innerHTML = toolsHtml(j);
      var sp = Object.assign({ _c: "bench" }, j.spy);
      K.table($("x-big"), [{ k: "n", h: "Coin", l: 1, f: function (r) { return esc(r.s === "SPY" ? "S&P 500" : r.n) + (r.s === "SPY" ? "" : " <small>" + esc(r.s) + "</small>"); } }, { k: "p", h: "Price", f: function (r) { return r.p ? K.price(r.p) : ""; } }, { k: "a", h: "Day", s: function (r) { return r.d1; }, f: function (r) { return sg(r.d1, 1); } }, { k: "b", h: "Week", s: function (r) { return r.d7; }, f: function (r) { return sg(r.d7, 1); } }, { k: "c", h: "Month", s: function (r) { return r.m1; }, f: function (r) { return sg(r.m1, 0); } }, { k: "y", h: "Year", s: function (r) { return r.y1; }, f: function (r) { return sg(r.y1, 0); } }, { k: "h", h: "Under its<br>high", s: function (r) { return r.hi; }, f: function (r) { return pct(r.hi, 0); } }, { k: "m", h: "Value", s: function (r) { return r.mc; }, f: function (r) { return r.mc ? K.big(r.mc) : ""; } }], j.big, { top: [sp], id: "x-big-t", sort: "m" });
      var F = function (v) { return pct(v, 0, true); }; $("x-up").innerHTML = K.bars(j.up.map(function (x) { return [x.s, x.d7, x.n + ": " + pct(x.m1, 0, true) + " in a month"]; }), F, { color: "#338ced" }); $("x-down").innerHTML = K.bars(j.down.map(function (x) { return [x.s, x.d7, x.n + ": " + pct(x.m1, 0, true) + " in a month"]; }), F);
      d.body.setAttribute("data-cdk-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-cdk-ready", "error"); $("x-status").textContent = "Could not read the file (" + (e && e.message || e) + ")."; $("x-read").textContent = "It is written once a day; try again in a minute."; if (win.console) win.console.error(e); });
  }
  var api = { mount: mount, read: read, toolsHtml: toolsHtml }; if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHCryptoDesk = api;
})(typeof window !== "undefined" ? window : globalThis);
