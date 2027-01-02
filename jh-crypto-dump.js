/* jh-crypto-dump.js 1.0.0 - the top of crypto-risk.html: data/crypto-dump.json, written once a day by justhodl-crypto-markets. The old gauge's score was blank
   because two of its parts could not be trusted; this one counts what really followed each warning sign. Khalid, 2026-12-31 22:52 UTC: "Add all the popular
   crypto tools and all the crypto data from all the top crypto paltforms that my system dont have". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc;
  var W = { edge: ["Held up twice", "#34d399"], hint: ["Weak hint", "#f5b343"], none: ["No edge", "#f87171"], short: ["Too few cases", "#94a3b8"] };
  function read(j) {
    var up = j.score > j.usual + 5, dn = j.score < j.usual - 5, o = j.options;
    return "<b>Bitcoin's chance of falling 20% or more within 90 days is about " + j.score + " in 100, " + (up ? "above" : dn ? "below" : "close to") + " the usual " + j.usual + ".</b><ul>" +
      "<li><b>Why:</b> it is " + K.num(j.age / 30.4) + " months since the last halving. Falls came mostly 16 to 28 months after one, but that rests on only four halvings.</li>" +
      "<li><b>A 30% fall:</b> " + pct(j.now["90_30"].like, 0) + " within 90 days. <b>20% within 30 days:</b> " + pct(j.now["30_20"].like, 0) + ".</li>" +
      (o ? "<li><b>What options say:</b> a " + pct(o.dn20, 0) + " chance that it stands 20% lower on " + K.dt(o.e) + ".</li>" : "") +
      "<li><b>Other warning signs:</b> " + j.on + " of " + j.n + " are on. Most said little once luck is allowed for.</li></ul>";
  }
  function mount(win) {
    return K.page(win, "/data/crypto-dump.json", "data-cdu-ready", function (j, $) {
      $("x-read").innerHTML = read(j);
      $("x-tiles").innerHTML = K.tiles([["Dump risk", j.score + " of 100", "usual: " + j.usual], ["30% fall in 90 days", pct(j.now["90_30"].like, 0), "usual: " + pct(j.now["90_30"].usual, 0)], ["20% fall in 30 days", pct(j.now["30_20"].like, 0), "usual: " + pct(j.now["30_20"].usual, 0)], ["Warning signs on", j.on + " of " + j.n, ""], ["Daily swings, a year", K.num(j.vol) + "%", "last 30 days"]]);
      var c = function (k) { return function (r) { var x = r[k]; return x.on == null ? "<span class='mut'>too few</span>" : "<b>" + pct(x.on, 0) + "</b> <small>other days " + pct(x.off, 0) + "</small>"; }; };
      K.table($("x-signs"), [{ k: "n", h: "Sign", l: 1, f: function (r) { return "<span data-tip='" + esc(r.what) + "'>" + esc(r.n) + "</span>"; } }, { k: "o", h: "Today", f: function (r) { return r.on == null ? "–" : r.on ? "<b style='color:#f5b343'>On</b>" : "<span class='mut'>off</span>"; } }, { k: "l", h: "Falls of 20% within<br>90 days, since 2018", f: c("late") }, { k: "e", h: "2013 to 2017", f: c("early") }, { k: "p", h: "Chance it was<br>luck, since 2018", f: function (r) { return r.late.p == null ? "–" : pct(r.late.p, 0); } }, { k: "v", h: "Verdict", l: 1, f: function (r) { var w = W[r.verdict]; return "<b style='color:" + w[1] + "'>" + w[0] + "</b>"; } }], j.signs, { id: "x-signs-t" });
      $("x-years").innerHTML = K.bars(Object.keys(j.years).reverse().map(function (y) { return [y, j.years[y], ""]; }), function (v) { return pct(v, 0); }, { color: K.COL.red });
    });
  }
  var api = { mount: mount, read: read };
  if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHCryptoDump = api;
})(typeof window !== "undefined" ? window : globalThis);
