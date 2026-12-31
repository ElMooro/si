/* jh-crypto-screener.js 1.0.0 - crypto-screener.html: data/crypto-screener.json from justhodl-crypto-desk. Khalid, 2026-12-31, crypto tools;
   2026-12-11: "Always i wabt the leaders at the top of tables and sp500 at top". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg;
  var FL = { dilution: ["Dilution", "Half as many coins again, or more, are still to be released: your share shrinks"], down90: ["Down 90%", "90% or more under its high. Few ever came back"], "new": ["New", "Less than a year of trading. The newest coins did worst in the test"], thin: ["Thin", "Trades less than 0.5% of its value a day: hard to get out"], crowded: ["Crowded", "Traders pay 50% a year or more to stay long"] };
  var C = {
    n: { k: "n", h: "Coin", l: 1, f: function (r) { return r.s === "SPY" ? "S&P 500" : "<span data-tip='" + esc(r.n) + "'>" + esc(r.s) + "</span> <small>" + esc(r.n.length > 18 ? r.n.slice(0, 17) + "…" : r.n) + "</small>"; } },
    p: { k: "p", h: "Price", s: function (r) { return r.p; }, f: function (r) { return r.p ? K.price(r.p) : ""; } }, mc: { k: "mc", h: "Value", s: function (r) { return r.mc; }, f: function (r) { return r.mc ? K.big(r.mc) : ""; } }
  };
  function P(k, h, n, tip, plain) { return { k: k, h: h, tip: tip, s: function (r) { return r[k]; }, f: function (r) { return plain ? pct(r[k], n) : sg(r[k], n); } }; }
  C.d1 = P("d1", "Day", 1); C.d7 = P("d7", "Week", 0); C.m1 = P("m1", "Month", 0); C.m3 = P("m3", "3 months", 0); C.y1 = P("y1", "Year", 0); C.by1 = P("by1", "Year against<br>Bitcoin", 0); C.hi = P("hi", "Under its<br>high", 0, "", 1); C.dd = P("dd", "Worst fall,<br>a year", 0, "", 1); C.vol = P("vol", "Swings<br>a year", 0, "", 1); C.t200 = P("t200", "Against 200-<br>day average", 0); C.buy = P("buy", "Net bought,<br>30 days", 1, "Buyers' orders less sellers', as a share of what traded"); C.dil = P("dil", "Coins still<br>to come", 0, "Coins not released yet, against those out now", 1); C.hy = P("hy", "Paid to<br>holders", 1, "Paid to holders in 30 days, carried over a year, against the coin's value", 1);
  C.beta = { k: "beta", h: "Swing against<br>Bitcoin", s: function (r) { return r.beta; }, f: function (r) { return r.beta == null ? "–" : r.beta.toFixed(1) + "x"; } }; C.fund = { k: "fund", h: "Cost to<br>stay long", tip: "Funding across exchanges, a year. Under zero, sellers pay", s: function (r) { return r.fund; }, f: function (r) { return r.fund == null ? "<span class='mut'>–</span>" : pct(r.fund / 100, 0, true); } }; C.oimc = P("oimc", "Open bets to<br>its value", 1, "", 1);
  C.pf = { k: "pf", h: "Price in years<br>of fees", s: function (r) { return r.pf == null ? null : -r.pf; }, f: function (r) { return r.pf == null ? "<span class='mut'>–</span>" : K.num(r.pf, r.pf < 10 ? 1 : 0); } }; C.f30 = { k: "f30", h: "Fees,<br>30 days", s: function (r) { return r.f30; }, f: function (r) { return r.f30 ? K.big(r.f30) : "<span class='mut'>–</span>"; } };
  C.fl = { k: "fl", h: "Warnings", l: 1, s: function (r) { return -(r.fl || []).length; }, f: function (r) { return (r.fl || []).map(function (q) { return "<span class='jc-chip r' data-tip='" + FL[q][1] + "'>" + FL[q][0] + "</span>"; }).join(" "); } };
  var V = [
    { id: "big", n: "Largest", c: "p mc d7 m1 m3 y1 hi t200 vol fl", s: "mc", f: function () { return true; } },
    { id: "strong", n: "Strongest over a year", c: "p mc y1 by1 m3 m1 dd hi t200 fl", s: "y1", f: function (r) { return r.y1 != null; } },
    { id: "trend", n: "In an uptrend", c: "p mc t200 m1 m3 y1 dd vol fund fl", s: "t200", f: function (r) { return r.t200 > 0 && r.up28 && r.up91; }, w: "Above the 200-day average and up over 4 weeks and 3 months: the rules that held up best on Bitcoin. On other coins they made falls smaller far more often than they made money." },
    { id: "calm", n: "Smallest falls", c: "p mc dd vol beta y1 hi m3 fl", s: "dd", f: function (r) { return r.dd != null && r.days > 365; } },
    { id: "fees", n: "Cheap for the fees", c: "p mc pf f30 hy y1 dil fl", s: "pf", f: function (r) { return r.pf != null && r.f30 >= 3e5; }, w: "Cheap against fees has not been tested as a reason to buy. Fees can vanish, and new coins dilute you." },
    { id: "bought", n: "Bought most", c: "p mc buy m1 m3 y1 fund fl", s: "buy", f: function (r) { return r.buy != null; } },
    { id: "crowd", n: "Costly to stay long", c: "p mc fund oimc m1 m3 vol fl", s: "fund", f: function (r) { return r.fund != null; } },
    { id: "down", n: "Weakest", c: "p mc y1 m3 hi dil fl", s: "y1", d: 1, f: function (r) { return r.y1 != null; } }];
  function pass(r, st) { return (!st.min || r.mc >= st.min) && (!st.clean || !(r.fl || []).length) && (!st.q || (r.s + " " + r.n).toLowerCase().indexOf(st.q) >= 0); }
  function map(el, rows, spy) {
    var W = Math.max(320, el.clientWidth || 900), H = W < 560 ? 320 : 420, L = 52, R = 14, T = 12, B = 34, xs = rows.filter(function (r) { return r.r <= 130 && r.dd != null && r.y1 != null; }), cap = 2, X = function (v) { return L + (W - L - R) * (-v); }, Y = function (v) { return T + (H - T - B) * (1 - (Math.min(cap, v) + 1) / (cap + 1)); };
    var s = "<svg viewBox='0 0 " + W + " " + H + "' role='img' aria-label='Return against worst fall'>"; [-1, -.5, 0, .5, 1, 1.5, 2].forEach(function (v) { s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + Y(v) + "' y2='" + Y(v) + "' stroke='" + (v ? "#1a1e26" : "#3a4150") + "'/><text x='" + (L - 6) + "' y='" + (Y(v) + 4) + "' text-anchor='end'>" + pct(v, 0, true) + "</text>"; });
    [0, -.25, -.5, -.75, -1].forEach(function (v) { s += "<text x='" + X(v) + "' y='" + (H - 16) + "' text-anchor='" + (v === 0 ? "start" : v === -1 ? "end" : "middle") + "'>" + pct(v, 0) + "</text>"; }); s += "<text class='o' x='" + (L + (W - L - R) / 2) + "' y='" + (H - 2) + "' text-anchor='middle'>Worst fall in the year</text>";
    var used = []; xs.sort(function (a, b) { return b.mc - a.mc; }).slice(0, 100).forEach(function (r) { var x = X(r.dd), y = Y(r.y1), c = r.s === "BTC" ? K.COL.btc : K.COL.rule; s += "<circle cx='" + x.toFixed(1) + "' cy='" + y.toFixed(1) + "' r='" + (r.s === "BTC" ? 7 : 5) + "' fill='" + c + "' stroke='#000' stroke-width='2' data-tip='" + esc(r.n + ": " + pct(r.y1, 0, true) + " in a year, worst fall " + pct(r.dd, 0)) + "'/>"; if ((r.r <= 12 || r.y1 > .3) && !used.some(function (u) { return Math.abs(u[0] - x) < 42 && Math.abs(u[1] - y) < 13; })) { used.push([x, y]); s += "<text class='v' x='" + (x + 8).toFixed(1) + "' y='" + (y + 4).toFixed(1) + "'>" + esc(r.s) + "</text>"; } });
    s += "<circle cx='" + X(spy.dd) + "' cy='" + Y(spy.y1) + "' r='7' fill='" + K.COL.spy + "' stroke='#000' stroke-width='2' data-tip='S&amp;P 500: " + pct(spy.y1, 0, true) + " in a year, worst fall " + pct(spy.dd, 0) + "'/><text class='v' x='" + (X(spy.dd) + 10) + "' y='" + (Y(spy.y1) + 4) + "'>S&amp;P 500</text>"; el.className = "jc-ch"; el.innerHTML = s + "</svg>";
  }
  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); }; K.start(win);
    K.get(win, "/data/crypto-screener.json").then(function (j) {
      var st = { min: 0, clean: 0, q: "" }, cur = V[0], spy = Object.assign({ _c: "bench" }, j.spy), btc = Object.assign({ _c: "base" }, j.rows.filter(function (r) { return r.s === "BTC"; })[0]), rows = j.rows.filter(function (r) { return r.s !== "BTC"; }), s = j.sum;
      $("x-status").textContent = "Prices through " + K.dt(j.as_of) + " · built " + String(j.generated_at).slice(0, 16).replace("T", " ") + " UTC";
      $("x-read").innerHTML = "<b>" + s.up1y + " of the " + s.top + " largest coins are up over a year, and " + s.over200 + " of the " + s.with200 + " with enough history stand above their 200-day average.</b> " + s.flagged + " of " + j.n + " coins carry two warnings or more. In the tests, no way of picking coins beat just holding Bitcoin in both periods.";
      $("x-tiles").innerHTML = K.tiles([["Up in a week", s.up7 + " of " + s.top, "of the largest"], ["Up in a month", s.up30 + " of " + s.top, ""], ["Up in a year", s.up1y + " of " + s.top, "S&P 500: " + pct(j.spy.y1, 0, true)], ["Above the 200-day average", s.over200 + " of " + s.with200, ""], ["Coins on the table", K.num(j.n), "stablecoins and copies left out"]]);
      var h = win.location.hash.slice(1); V.forEach(function (v) { if (h === "v-" + v.id) cur = v; });
      $("x-filt").innerHTML = "<input id='x-q' type='search' placeholder='Find a coin' aria-label='Find a coin'><select id='x-min' aria-label='Smallest value'><option value='0'>Any size</option><option value='50000000'>Over $50M</option><option value='250000000'>Over $250M</option><option value='1000000000'>Over $1B</option><option value='10000000000'>Over $10B</option></select><button id='x-clean'>No warnings</button>";
      function draw() {
        $("x-views").innerHTML = V.map(function (v) { return "<button data-v='" + v.id + "'" + (v === cur ? " class='on'" : "") + ">" + v.n + "</button>"; }).join("");
        var r = rows.filter(function (x) { return cur.f(x) && pass(x, st); }); $("x-count").innerHTML = K.num(r.length) + " coins. " + (cur.w || "");
        var el = $("x-coins").cloneNode(false); $("x-coins").replaceWith(el); K.table(el, [C.n].concat(cur.c.split(" ").map(function (k) { return C[k]; })), r, { top: [spy, btc], sort: cur.s, dir: cur.d ? 1 : -1, limit: 60, id: "x-coins-t" });
      }
      $("x-views").onclick = function (e) { var b = e.target.closest("[data-v]"); if (!b) return; cur = V.filter(function (v) { return v.id === b.dataset.v; })[0]; draw(); };
      $("x-q").oninput = function () { st.q = this.value.trim().toLowerCase(); draw(); }; $("x-min").onchange = function () { st.min = +this.value; draw(); }; $("x-clean").onclick = function () { st.clean = !st.clean; this.classList.toggle("on", !!st.clean); draw(); }; draw();
      var one = Object.assign({}, btc); map($("x-map"), rows.concat([one]), j.spy); var tm; win.addEventListener("resize", function () { win.clearTimeout(tm); tm = win.setTimeout(function () { map($("x-map"), rows.concat([one]), j.spy); }, 200); });
      $("x-flags").innerHTML = "<ul>" + Object.keys(FL).map(function (k) { return "<li><b>" + FL[k][0] + ":</b> " + FL[k][1] + ".</li>"; }).join("") + "</ul>";
      $("x-method").textContent = "Returns and values: every coin CoinMarketCap ranks in its first thousand. Falls, swings and trends: Binance bars, for coins it lists. Funding and open bets: eleven exchanges. Fees: the last 30 days carried over a year. " + j.credit;
      d.body.setAttribute("data-csc-ready", "1");
    }).catch(function (e) { d.body.setAttribute("data-csc-ready", "error"); $("x-status").textContent = "Could not read the file (" + (e && e.message || e) + ")."; $("x-read").textContent = "It is written once a day; try again in a minute."; if (win.console) win.console.error(e); });
  }
  var api = { mount: mount, V: V, FL: FL, pass: pass }; if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHCryptoScreener = api;
})(typeof window !== "undefined" ? window : globalThis);
