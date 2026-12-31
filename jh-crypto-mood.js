/* jh-crypto-mood.js 1.0.0 - crypto-mood.html: data/crypto-mood.json, written once a day by justhodl-crypto-markets. Khalid, 2026-12-31 21:14 UTC: "The next big gap i think my system need
   coverage on is crypto tool. My system barely have any crypto tool". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg, big = K.big, num = K.num;
  function word(v) { return v <= 20 ? "extreme fear" : v <= 40 ? "fear" : v <= 60 ? "neither fear nor greed" : v < 80 ? "greed" : "extreme greed"; }
  function read(j) {
    var n = j.now, z = j.zones[0];
    return "<b>It is " + word(n.fg) + ": " + n.fg + " of 100" + (n.low && n.run > 2 ? ", under 26 for " + n.run + " days" : "") + ".</b><ul>" +
      (z && z.h365 ? "<li><b>After extreme fear:</b> Bitcoin was higher a year later on " + pct(z.h365[1], 0) + " of days, but 90 days later on only " + pct(z.h90[1], 0) + ". Fear alone was no reason to buy.</li>" : "") +
      (n.wiki_x ? "<li><b>Attention:</b> " + (n.wiki_x < .85 ? "few people are looking" : n.wiki_x > 1.5 ? "many people are looking" : "about as many people look as usual") + ", " + pct(n.wiki_x - 1, 0, true) + " against the past year.</li>" : "") +
      (j.odds.length ? "<li><b>Bettors:</b> " + j.odds.length + " open questions with real money are below.</li>" : "") + "</ul>";
  }
  function mount(win) {
    return K.page(win, "/data/crypto-mood.json", "data-cmo-ready", function (j, $) {
      $("x-read").innerHTML = read(j); var n = j.now;
      $("x-tiles").innerHTML = K.tiles([["Fear and greed", n.fg, word(n.fg)], ["A week ago", n.fg_w, word(n.fg_w)], ["A month ago", n.fg_m, word(n.fg_m)], ["A year ago", n.fg_y, word(n.fg_y)], ["People looking Bitcoin up", n.wiki ? num(n.wiki) : "–", n.wiki ? "a day, " + sg(n.wiki_y, 0) + " in a year" : ""]]);
      K.line($("x-fg"), { series: [{ id: "fg", name: "Fear and greed", color: K.COL.gold, d: j.series.fg.d, v: j.series.fg.v, diff: 1 }], range: "1Y", year: true, zero: true, bands: [{ a: 0, b: 20, color: K.COL.red }, { a: 80, b: 100, color: K.COL.green }], refs: [{ v: 20, name: "Extreme fear, 20", keep: 1 }, { v: 80, name: "Extreme greed, 80", keep: 1 }], fmt: function (v) { return Math.round(v); } });
      function c(x) { return x ? sg(x[0], 0) + " <small>up on " + pct(x[1], 0) + "</small>" : "<span class='mut'>too few</span>"; }
      K.table($("x-zones"), [{ k: "n", h: "When it stood at", l: 1, f: function (r) { return esc(r.n); } }, { k: "d", h: "Days", f: function (r) { return num(r.days); } }, { k: "a", h: "Bitcoin 30 days<br>later, middle", f: function (r) { return c(r.h30); } }, { k: "b", h: "90 days<br>later", f: function (r) { return c(r.h90); } }, { k: "e", h: "A year<br>later", f: function (r) { return c(r.h365); } }], j.zones, { id: "x-zones-t" });
      var T = j.touch || {}, tb = ["up", "down"].filter(function (k) { return T[k] && T[k].length; }).map(function (k) { return "<div><h3>" + (k === "up" ? "Will Bitcoin rise to this price?" : "Will it fall to this price?") + "</h3><p class='jc-note'>By " + K.dt(T[k][0][3]) + ", on Kalshi</p>" + K.bars(T[k].slice(0, 12).map(function (r) { return [K.price(r[0]), r[1]]; }), function (v) { return pct(v, v < .1 ? 1 : 0); }, { color: k === "up" ? K.COL.spy : K.COL.red }) + "</div>"; }).join("");
      $("x-odds").innerHTML = (tb ? "<div class='jc-two'>" + tb + "</div>" : "") + (j.odds.length ? "<div class='jc-two'>" + j.odds.map(function (o) { return "<div><h3>" + esc(o.q) + "</h3><p class='jc-note'>" + big(o.vol) + " bet, open until " + K.dt(o.end) + "</p>" + K.bars(o.rows.slice(0, 10).map(function (r) { return [r[0], r[1]]; }), function (v) { return pct(v, v < .1 ? 1 : 0); }, { color: K.COL.eth }) + "</div>"; }).join("") + "</div>" : tb ? "" : "<p class='jc-note'>No open question with enough money on it today.</p>");
      if (j.series.wiki) K.line($("x-wiki"), { series: [{ id: "wiki", name: "Readers a day", color: K.COL.spy, d: j.series.wiki.d, v: j.series.wiki.v }], log: true, year: true, fmt: function (v) { return big(v, false); } });
      $("x-test-r").innerHTML = K.tested(j.tests); K.tests($("x-test"), j.tests, "90", { id: "x-test-t" });
    });
  }
  var api = { mount: mount, read: read, word: word };
  if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHCryptoMood = api;
})(typeof window !== "undefined" ? window : globalThis);
