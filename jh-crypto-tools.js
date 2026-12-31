/* jh-crypto-tools.js 1.0.0 - crypto-tools.html: data/crypto-tools.json, written once a day by justhodl-crypto-radar. Khalid, 2026-12-31 22:52 UTC: "Add all the popular crypto tools and all the
   crypto data from all the top crypto paltforms that my system dont have". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg, big = K.big, num = K.num;
  /* {in, week, once, d, a, b}: money put in every week from a day on, what it is worth, and what the same total would be worth if bought on the first day */
  function sum(d, p, from, amt) {
    var i = 0; while (i < d.length && (d[i] < from || p[i] == null)) i++; if (i >= d.length - 1) return null;
    var got = 0, put = 0, A = [], I = [], n = 0; for (var k = i; k < d.length; k++) if (p[k] != null) n++; var tot = n * amt, B = [], once = tot / p[i], low = 0, last = null, D = [];
    for (k = i; k < d.length; k++) { if (p[k] == null) continue; got += amt / p[k]; put += amt; last = p[k]; D.push(d[k]); A.push(got * last); B.push(once * last); I.push(put); low = Math.min(low, got * last / put - 1); }
    return { from: D[0], put: put, week: got * last, once: once * last, cost: put / got, last: last, low: low, D: D, A: A, B: B, I: I };
  }
  function pull(g) { return g.rate["30"].gap - g.rate["30"].other > 7 && g.rate["90"].gap - g.rate["90"].other > 5; }
  function read(j) {
    var b = j.drip.rows[0], s = j.drip.rows.filter(function (r) { return r.id === "SPX"; })[0], g = j.gaps, w = g && g.rate["7"];
    return "<b>Buying all at once beat a year of weekly buying from " + b.won + " of 100 starts in Bitcoin and " + s.won + " in the S&P 500.</b><ul><li><b>What the weekly way buys you:</b> smaller falls on the way. In Bitcoin the middle low was " + pct(b.low_d, 0, true) + " instead of " + pct(b.low_l, 0, true) + ".</li>" + (w ? "<li><b>CME gaps:</b> " + w.gap + " of 100 were filled within a week, but so was " + w.other + " of 100 for any other price that close. After a month it is " + g.rate["30"].gap + " against " + g.rate["30"].other + ": " + (pull(g) ? "gaps did pull the price a little more than other levels.</li>" : "a gap pulls the price no more than any nearby level.</li>") : "") + "</ul>";
  }
  function mount(win) {
    return K.page(win, "/data/crypto-tools.json", "data-cto-ready", function (j, $) {
      var P = j.drip, g = j.gaps; $("x-read").innerHTML = read(j);
      $("x-tiles").innerHTML = K.tiles(P.rows.map(function (r) { return [esc(r.n) + ": all at once won", r.won + "%", "of " + r.starts + " starts since " + r.since.slice(0, 4)]; }));
      var st = win.document.createElement("style"); st.textContent = "#x-form{display:flex;gap:14px;flex-wrap:wrap;margin:8px 0}#x-form label{color:#9aa3b2;font-size:13px}#x-form input{background:#0b0d12;border:1px solid #2a303c;color:#e8ebf1;border-radius:8px;padding:7px 10px;font:inherit;font-size:16px;width:130px;color-scheme:dark}"; win.document.head.appendChild(st);
      var a = "BTC", from = $("x-from"), amt = $("x-amt"); from.value = P.d[Math.max(0, P.d.length - 262)]; from.max = P.d[P.d.length - 8];
      function go() {
        var v = Math.max(1, Math.min(1e6, +amt.value || 50)), r = sum(P.d, P.p[a], from.value || P.d[0], v); if (!r) { $("x-drip-r").textContent = "Pick an earlier day."; $("x-drip").innerHTML = ""; return; }
        $("x-drip-r").innerHTML = "<b>$" + num(v) + " a week in " + esc(P.names[a]) + " since " + K.dt(r.from) + ": $" + num(r.put) + " in, $" + num(r.week) + " now (" + pct(r.week / r.put - 1, 0, true) + ").</b> The same $" + num(r.put) + " bought on the first day: $" + num(r.once) + " (" + pct(r.once / r.put - 1, 0, true) + "). Your average price would be " + K.price(r.cost) + (a === "SPX" || a === "GLD" ? " on this scale" : "") + "; at the lowest point you were " + pct(-r.low, 0) + " under what you had put in.";
        K.line($("x-drip"), { series: [{ id: "w", name: "A little every week", short: "weekly", color: K.COL.btc, d: r.D, v: r.A }, { id: "o", name: "All on the first day", short: "at once", color: K.COL.spy, d: r.D, v: r.B }, { id: "i", name: "Money put in", short: "put in", color: "#8a93a3", d: r.D, v: r.I }], zero: true, ranges: false, fmt: function (x) { return big(x); } });
      }
      K.pick($("x-a"), P.rows.map(function (r) { return [r.id, r.n]; }), a, function (k) { a = k; go(); }); from.addEventListener("change", go); amt.addEventListener("input", go);
      K.table($("x-drip-t"), [{ k: "id", h: "Asset", l: 1, f: function (r) { return "<b>" + esc(r.n) + "</b> <small>since " + r.since.slice(0, 4) + "</small>"; } }, { k: "w", h: "At once<br>did better", f: function (r) { return r.won + "%"; } }, { k: "l", h: "At once,<br>middle result", f: function (r) { return sg(r.lump, 0); } }, { k: "d", h: "Weekly,<br>middle result", f: function (r) { return sg(r.drip, 0); } }, { k: "a", h: "At once,<br>lost money", f: function (r) { return r.bad_l + "%"; } }, { k: "b", h: "Weekly,<br>lost money", f: function (r) { return r.bad_d + "%"; } }, { k: "x", h: "At once,<br>middle low", f: function (r) { return pct(r.low_l, 0, true); } }, { k: "y", h: "Weekly,<br>middle low", f: function (r) { return pct(r.low_d, 0, true); } }], P.rows.slice().sort(function (x, y) { return (y.id === "SPX") - (x.id === "SPX"); }), { id: "x-drip-tt" });
      if (!g) { $("x-gap-r").textContent = "The CME prices were not read today."; return; }
      $("x-gap-r").innerHTML = "<b>" + g.ever + "% of the " + g.n + " gaps since Dec 2017 were filled in the end, and " + g.open.length + " are still open.</b> That sounds like a rule, but prices wander, so most nearby prices get visited. " + (pull(g) ? "Gaps were filled a little more often than that." : "Betting on a fill gave no advantage.");
      K.table($("x-gap"), [{ k: "h", h: "Within", l: 1, f: function (r) { return r.h; } }, { k: "g", h: "Gaps filled", f: function (r) { return "<b>" + r.gap + "%</b>"; } }, { k: "o", h: "Any other price<br>that close", f: function (r) { return r.other + "%"; } }, { k: "n", h: "Gaps", f: function (r) { return num(r.n); } }], [["7", "A week"], ["30", "A month"], ["90", "A quarter"]].map(function (x) { return Object.assign({ h: x[1] }, g.rate[x[0]]); }), { id: "x-gap-t" });
      K.table($("x-open"), [{ k: "d", h: "Weekend<br>before", l: 1, f: function (r) { return K.dt(r.d); } }, { k: "f", h: "Would fill at", f: function (r) { return K.price(r.from); } }, { k: "t", h: "Opened at", f: function (r) { return K.price(r.to); } }, { k: "g", h: "Jump", f: function (r) { return sg(r.g, 1); } }, { k: "a", h: "From today's<br>price", f: function (r) { return pct(r.away, 0, true); } }], g.open, { limit: 20, id: "x-open-t" });
    });
  }
  var api = { mount: mount, read: read, sum: sum };
  if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHCryptoTools = api;
})(typeof window !== "undefined" ? window : globalThis);
