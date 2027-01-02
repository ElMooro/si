/* jh-crypto-cycle.js 1.0.0 - crypto-cycle.html: data/bitcoin-cycle.json, written once a day by justhodl-bitcoin-onchain from Bitview's open chain data. Khalid, 2026-12-31 22:52 UTC: "Add all the popular
   crypto tools and all the crypto data from all the top crypto paltforms that my system dont have". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg, big = K.big, num = K.num;
  var ST = { bottom: ["Bottom signal on", "#3ec97a"], top: ["Top signal on", "#ff6b78"], middle: ["Neither", "#7d8594"] };
  function val(r, v) { return v == null ? "–" : r.how === "p" ? num(v, 1) + "%" : Math.abs(v) >= 100 ? num(v) : Math.abs(v) >= 10 ? v.toFixed(1) : Math.abs(v) >= .01 ? v.toFixed(2) : v.toPrecision(2); }
  function lev(t, r) { return t == null ? null : t === "r95" ? "over" : t === "r5" ? "under" : val(r, t); }
  function read(j) {
    var t = j.tests[0], e = t.h["365"].early || {}, l = t.h["365"].late || {};
    return "<b>" + j.bottom + " of " + j.n_bottom + " bottom signals are on, and " + j.top + " of " + j.n_top + " top signals.</b><ul><li><b>What it was worth:</b> none of the " + j.n_tests + " signals told good years from bad in both halves of history by more than luck" + (j.edge ? ", except " + j.edge : "") + ".</li>" +
      (l.mid != null ? "<li><b>A third or more at once:</b> Bitcoin's middle result a year later was " + pct(l.mid, 0, true) + " since 2018, against " + pct(l.rest_mid, 0, true) + " on other days. It happened in only a few stretches" + (e.mid != null && e.mid < e.rest_mid ? ", and before 2018 it did worse than other days" : "") + ".</li>" : "") +
      "<li><b>Use:</b> to see how far a fall has gone, not as a day to buy.</li></ul>";
  }
  function bar(r) { return "<span class='rk' data-tip='Higher than on " + r.rank + " of 100 days of its past'><i style='left:" + r.rank + "%;background:" + ST[r.state][1] + "'></i></span>"; }
  function nx(r) { var x = r.state === "top" ? r.top : r.state === "bottom" ? r.bottom : r.bottom || r.top, l = x && x.late; if (!l || l.mid == null) return "<span class='mut'>too few</span>"; return sg(l.mid, 0) + " <small>other days " + pct(l.rest_mid, 0, true) + "</small>"; }
  function vd(r) { var x = r.state === "top" ? r.top : r.state === "bottom" ? r.bottom : r.bottom || r.top, w = K.WORD[x.verdict]; return "<span class='jc-chip " + w[0] + "'>" + w[1] + "</span>"; }
  function mount(win) {
    return K.page(win, "/data/bitcoin-cycle.json", "data-ccy-ready", function (j, $) {
      var d = win.document, st = d.createElement("style"); st.textContent = ".rk{display:inline-block;position:relative;width:110px;height:6px;border-radius:3px;background:#1d222c;vertical-align:middle}.rk i{position:absolute;top:-3px;width:4px;height:12px;border-radius:2px;margin-left:-2px}"; d.head.appendChild(st);
      $("x-read").innerHTML = read(j); var R = {}; j.rows.forEach(function (r) { R[r.id] = r; });
      $("x-tiles").innerHTML = K.tiles([["Bottom signals on", j.bottom + " of " + j.n_bottom, ""], ["Top signals on", j.top + " of " + j.n_top, ""]].concat(["mvrv_z", "nupl", "puell", "w200", "rsi"].filter(function (k) { return R[k]; }).map(function (k) { return [R[k].n, val(R[k], R[k].v), "a year ago " + val(R[k], R[k].y)]; })));
      var ord = { bottom: 0, top: 1, middle: 2 };
      function rows(f) {
        var q = $("x-rows").cloneNode(false); $("x-rows").replaceWith(q);
        K.table(q, [{ k: "n", h: "Signal", l: 1, f: function (r) { return "<b>" + esc(r.n) + "</b> <small>" + esc(r.what) + "</small>"; } }, { k: "s", h: "Today it says", l: 1, s: function (r) { return -ord[r.state]; }, f: function (r) { return "<b style='color:" + ST[r.state][1] + "'>" + ST[r.state][0] + "</b>"; } }, { k: "v", h: "Reading", f: function (r) { return val(r, r.v); } }, { k: "r", h: "In its own<br>history", s: function (r) { return r.rank; }, f: bar }, { k: "b", h: "Bottom<br>level", f: function (r) { return r.b == null ? "<span class='mut'>none</span>" : (r.b === "r5" ? "in its lowest 5%" : "under " + lev(r.b, r)); } }, { k: "t", h: "Top<br>level", f: function (r) { return r.t == null ? "<span class='mut'>none</span>" : (r.t === "r95" ? "in its highest 5%" : "over " + lev(r.t, r)); } }, { k: "x", h: "Bitcoin a year after,<br>since 2018", f: nx }, { k: "z", h: "Verdict", l: 1, f: vd }],
          j.rows.filter(function (r) { return !f || r.state === f; }).slice().sort(function (a, b) { return ord[a.state] - ord[b.state]; }), { id: "x-rows-t", limit: 40, pick: function (id) { one(id); $("s-one").scrollIntoView({ behavior: "smooth", block: "start" }); } });
      }
      K.pick($("x-f"), [["", "All " + j.rows.length], ["bottom", "Bottom signals on"], ["top", "Top signals on"]], "", rows);
      function one(id) {
        var r = R[id], s = j.series[id], refs = []; if (typeof r.t === "number") refs.push({ v: r.t, name: "Top level, " + val(r, r.t) }); if (typeof r.b === "number") refs.push({ v: r.b, name: "Bottom level, " + val(r, r.b), keep: 1 });
        var f = function (k, w) { var x = r[k]; if (!x) return ""; var l = x.late; return "<li><b>" + w + ":</b> on for " + num(x.days) + " days since 2012." + (l && l.mid != null ? " Since 2018 Bitcoin's middle year after it was " + pct(l.mid, 0, true) + ", other days " + pct(l.rest_mid, 0, true) + "." : " Too few days to say what follows.") + "</li>"; };
        $("x-one-r").innerHTML = "<b>" + esc(r.n) + ": " + val(r, r.v) + ", higher than on " + r.rank + " of 100 days of its past.</b> " + esc(r.what) + ".<ul>" + f("bottom", "Bottom level") + f("top", "Top level") + "</ul>";
        var pos = s.v.every(function (v) { return v == null || v > 0; }); K.line($("x-one"), { series: [{ id: id, name: r.n, color: K.COL.btc, d: s.d, v: s.v, diff: pos ? 0 : 1 }], year: true, log: pos && r.how === "x" && Math.max.apply(null, s.v) / Math.min.apply(null, s.v) > 12, refs: refs, fmt: function (v) { return val(r, v); } });
      }
      one("mvrv_z");
      K.line($("x-many"), { series: [{ id: "b", name: "Bottom signals on", short: "bottom", color: "#3ec97a", d: j.hist.bottom.d, v: j.hist.bottom.v }, { id: "t", name: "Top signals on", short: "top", color: "#ff6b78", d: j.hist.top.d, v: j.hist.top.v }], zero: true, fmt: function (v) { return Math.round(v) + "%"; } });
      K.line($("x-price"), { series: [{ id: "p", name: "Bitcoin", color: K.COL.btc, d: j.hist.price.d, v: j.hist.price.v }], log: true, fmt: K.price });
      $("x-test-r").innerHTML = K.tested(j.tests); K.tests($("x-test"), j.tests, "365", { id: "x-test-t" });
    });
  }
  var api = { mount: mount, read: read, val: val };
  if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHCryptoCycle = api;
})(typeof window !== "undefined" ? window : globalThis);
