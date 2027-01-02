/* jh-crypto-buzz.js 1.0.0 - crypto-buzz.html: data/crypto-buzz.json, written once a day by justhodl-crypto-radar. Khalid, 2026-12-31 22:52 UTC: "Add all the popular crypto tools and all the
   crypto data from all the top crypto paltforms that my system dont have". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg, big = K.big, num = K.num;
  function read(j) {
    var t = j.rows[0], d = j.dev.filter(function (r) { return r.chg != null; }), up = d.filter(function (r) { return r.chg > .15; }).sort(function (a, b) { return b.chg - a.chg; }), dn = d.filter(function (r) { return r.chg < -.5; }).sort(function (a, b) { return a.chg - b.chg; }), all = j.rows.reduce(function (a, r) { return a + r.m; }, 0);
    function L(x) { return x.slice(0, 4).map(function (r) { return esc(r.n); }).join(", "); }
    return "<b>" + (t ? "Reddit is quiet about crypto: " + num(all) + " mentions in a day, " + pct(t.m / all, 0) + " of them " + esc(t.n) + "." : "Mentions were not read today.").replace("is quiet about", all > 1500 ? "is loud about" : all > 500 ? "talks about" : "is quiet about") + "</b><ul>" +
      (j.rise.length ? "<li><b>Suddenly talked about:</b> " + j.rise.map(esc).join(", ") + ". A jump in talk often comes after the price has jumped.</li>" : "<li><b>Suddenly talked about:</b> nothing today.</li>") +
      (up.length ? "<li><b>Building faster than usual:</b> " + L(up) + ".</li>" : "<li><b>Building faster than usual:</b> none today.</li>") + (dn.length ? "<li><b>Building much less:</b> " + L(dn) + ".</li>" : "") + "</ul>";
  }
  function spark(w) { var m = Math.max.apply(null, w.concat([1])), a = w.slice(0, -1); return "<svg class='sp' viewBox='0 0 130 24' width='130' height='24' aria-hidden='true'>" + a.map(function (v, i) { var h = Math.max(.6, 22 * v / m); return "<rect x='" + (i * 2.54).toFixed(1) + "' width='1.9' y='" + (23 - h).toFixed(1) + "' height='" + h.toFixed(1) + "' fill='" + (i >= a.length - 4 ? K.COL.btc : "#4a5568") + "'/>"; }).join("") + "</svg>"; }
  function mount(win) {
    return K.page(win, "/data/crypto-buzz.json", "data-cbz-ready", function (j, $) {
      $("x-read").innerHTML = read(j); var a = j.dev.reduce(function (x, r) { return x + r.m; }, 0), y = j.dev.reduce(function (x, r) { return x + r.y; }, 0), all = j.rows.reduce(function (x, r) { return x + r.m; }, 0), was = j.rows.reduce(function (x, r) { return x + r.was; }, 0);
      $("x-tiles").innerHTML = K.tiles([["Mentions in a day", num(all), "the day before " + num(was)], ["Most searched", j.trend[0] ? esc(j.trend[0].id) : "–", j.trend[0] ? sg((j.trend[0].d || 0) / 100, 1) + " in a day" : ""], ["Code changes, four weeks", num(a), "in " + j.dev.length + " projects"], ["Against their usual pace", y ? pct(a / 4 / (y / 51) - 1, 0, true) : "–", ""]]);
      K.table($("x-talk"), [{ k: "id", h: "Coin", l: 1, f: function (r) { return "<b>" + esc(r.id) + "</b> <small>" + esc(r.n) + "</small>"; } }, { k: "m", h: "Mentions", s: function (r) { return r.m; }, f: function (r) { return num(r.m); } }, { k: "w", h: "The day<br>before", f: function (r) { return num(r.was); } }].concat(j.days > 5 ? [{ k: "a", h: "Week's<br>average", f: function (r) { return r.avg == null ? "–" : num(r.avg, 1); } }] : []).concat([{ k: "d", h: "Price,<br>a day", s: function (r) { return r.d; }, f: function (r) { return r.d == null ? "–" : sg(r.d, 1); } }, { k: "x", h: "Price,<br>a week", s: function (r) { return r.w; }, f: function (r) { return r.w == null ? "–" : sg(r.w, 1); } }]), j.rows, { sort: "m", limit: 15, id: "x-talk-t" });
      K.table($("x-search"), [{ k: "id", h: "Coin", l: 1, f: function (r) { return "<b>" + esc(r.id) + "</b> <small>" + esc(r.n) + "</small>"; } }, { k: "r", h: "Rank<br>by size", f: function (r) { return r.rank || "–"; } }, { k: "d", h: "Price,<br>a day", s: function (r) { return r.d; }, f: function (r) { return r.d == null ? "–" : sg(r.d / 100, 1); } }], j.trend, { limit: 15, id: "x-search-t" });
      var S = { y: function (r) { return r.y; }, chg: function (r) { return r.chg; } };
      K.pick($("x-d"), [["y", "Most code in a year"], ["chg", "Speeding up"]], "y", function (k) {
        var q = $("x-dev").cloneNode(false); $("x-dev").replaceWith(q);
        K.table(q, [{ k: "id", h: "Project", l: 1, f: function (r) { return "<b>" + esc(r.n) + "</b> <small>" + esc(r.id) + "</small>"; } }, { k: "y", h: "Changes<br>in a year", s: S.y, f: function (r) { return num(r.y); } }, { k: "m", h: "Last four<br>weeks", s: function (r) { return r.m; }, f: function (r) { return num(r.m); } }, { k: "chg", h: "Against its<br>usual pace", s: S.chg, f: function (r) { return r.chg == null ? "–" : sg(r.chg, 0); } }, { k: "s", h: "Week by week, a year", l: 1, f: function (r) { return spark(r.w); } }, { k: "p", h: "Its coin,<br>a year", s: function (r) { return r.px_y; }, f: function (r) { return r.px_y == null ? "–" : sg(r.px_y, 0); } }], j.dev, { sort: k, limit: 40, id: "x-dev-t" });
      });
    });
  }
  var api = { mount: mount, read: read };
  if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHCryptoBuzz = api;
})(typeof window !== "undefined" ? window : globalThis);
