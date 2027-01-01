/* jh-crypto-network.js 1.0.0 - crypto-network.html: data/bitcoin-network.json, written once a day by justhodl-bitcoin-onchain from Bitview's open chain data. Khalid, 2026-12-31 22:52 UTC: "Add all the popular
   crypto tools and all the crypto data from all the top crypto paltforms that my system dont have". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg, big = K.big, num = K.num;
  var C = [K.COL.btc, K.COL.spy, K.COL.rule, K.COL.gold, K.COL.pink, K.COL.eth, K.COL.green, K.COL.red, K.COL.grey, "#2fb3c9"];
  function eh(v) { return v == null ? "–" : (v >= 1e18 ? num(v / 1e18, v < 1e19 ? 1 : 0) + " EH/s" : v >= 1e15 ? num(v / 1e15) + " PH/s" : v >= 1e12 ? num(v / 1e12) + " TH/s" : num(v / 1e9) + " GH/s"); }
  function read(j) {
    var n = j.now, up = n.next > 0;
    return "<b>Mining power is " + pct(Math.abs(n.hashrate_y), 0) + (n.hashrate_y < 0 ? " lower" : " higher") + " than a year ago and " + pct(Math.abs(n.hashrate_high), 0) + " under its record.</b><ul>" +
      "<li><b>Income:</b> a machine earns " + pct(Math.abs(n.price_y), 0) + (n.price_y < 0 ? " less" : " more") + " than a year ago.</li>" +
      (n.next != null ? "<li><b>Next difficulty change:</b> about " + (up ? "+" : "−") + num(Math.abs(n.next), 1) + "%" + (n.next_at ? " around " + K.dt(new Date(n.next_at).toISOString().slice(0, 10)) : "") + ", after " + (n.prev > 0 ? "+" : "−") + num(Math.abs(n.prev), 1) + "% last time.</li>" : "") +
      "<li><b>Two largest pools:</b> " + num(n.top2) + "% of blocks together" + (n.top2 > 50 ? ", over half" : "") + ".</li><li><b>Fees:</b> " + num(n.fees, 1) + "% of miners' income; the rest is new coins, which halve again in about " + num(n.halving / 30.4) + " months.</li></ul>";
  }
  function mount(win) {
    return K.page(win, "/data/bitcoin-network.json", "data-cne-ready", function (j, $) {
      var n = j.now, s = j.series; $("x-read").innerHTML = read(j);
      $("x-tiles").innerHTML = K.tiles([["Mining power", eh(n.hashrate), sg(n.hashrate_y, 0) + " in a year"], ["A machine's income", "$" + num(n.price, 1), "a petahash a day, " + sg(n.price_y, 0) + " in a year"], ["Next difficulty change", n.next == null ? "–" : (n.next > 0 ? "+" : "−") + num(Math.abs(n.next), 1) + "%", ""], ["Transactions a day", num(n.tx), big(n.moved) + " moved"], ["Average fee", n.fee_usd == null ? "–" : "$" + n.fee_usd.toFixed(2), n.rate ? n.rate.fastestFee + " sat for the next block" : ""], ["Waiting in the queue", num(n.wait), "transactions"], ["Next halving", num(n.halving) + " days", ""]]);
      var P = { hashrate: ["Mining power", { fmt: eh, log: true, fall: true }], difficulty: ["Difficulty", { fmt: function (v) { return big(v, false); }, log: true, fall: true }], hash_price: ["A machine's income", { fmt: function (v) { return "$" + (v >= 100 ? num(v) : v.toFixed(0)); }, log: true, range: "5Y" }], fee_share: ["Fees in miners' income", { fmt: function (v) { return num(v, v < 10 ? 1 : 0) + "%"; }, zero: true }] };
      var U = { tx: ["Transactions a day", { fmt: function (v) { return big(v, false); } }], active: ["Active addresses a day", { fmt: function (v) { return big(v, false); } }], fullness: ["How full blocks are", { fmt: function (v) { return num(v) + "%"; }, zero: true }] };
      function sw(b, c, M, on) { K.pick($(b), Object.keys(M).filter(function (k) { return s[k]; }).map(function (k) { return [k, M[k][0]]; }), on, function (k) { K.line($(c), Object.assign({ series: [{ id: k, name: M[k][0], color: K.COL.btc, d: s[k].d, v: s[k].v, diff: /share|full/.test(k) ? 1 : 0 }], year: true }, M[k][1])); }); }
      sw("x-v", "x-chart", P, "hashrate"); sw("x-u", "x-use", U, "tx");
      K.line($("x-pools-c"), { series: j.keep.slice(0, 8).map(function (k, i) { return { id: k, name: j.names[k], color: C[i], d: j.share[k].d, v: j.share[k].v }; }), zero: true, range: "3Y", fmt: function (v) { return num(v) + "%"; } });
      K.table($("x-pools"), [{ k: "n", h: "Pool", l: 1, f: function (r) { return esc(r.n); } }, { k: "s", h: "Share of blocks,<br>30 days", s: function (r) { return r.share; }, f: function (r) { return num(r.share, 1) + "%"; } }, { k: "y", h: "A year ago", s: function (r) { return r.y; }, f: function (r) { return r.y == null ? "–" : num(r.y, 1) + "%"; } }, { k: "h", h: "Highest ever", s: function (r) { return r.high; }, f: function (r) { return num(r.high) + "%"; } }], j.pools, { sort: "s", limit: 15, id: "x-pools-t" });
      var ds = Object.keys(j.ln).sort(), mid = ds.map(function (d) { return j.ln[d][0]; }).sort(function (a, b) { return a - b; })[ds.length >> 1]; ds = ds.filter(function (d) { return j.ln[d][0] > mid / 5; });   /* a day the source answered with almost nothing is a missed reading, not an empty network */
      ds = ds.reduce(function (o, d) { var l = o[o.length - 1]; if (l && Date.parse(d) - Date.parse(l) > 12 * 864e5) o.push(new Date(Date.parse(l) + 864e5).toISOString().slice(0, 10)); o.push(d); return o; }, []);   /* months without a reading stay open in the line */
      if (ds.length > 5) K.line($("x-ln"), { series: [{ id: "ln", name: "Bitcoin locked in lightning", color: K.COL.gold, d: ds, v: ds.map(function (d) { return j.ln[d] && j.ln[d][0] > mid / 5 ? j.ln[d][0] : null; }) }], year: true, zero: true, fmt: function (v) { return num(v) + " BTC"; } }); else $("x-ln").innerHTML = "<p class='jc-note'>No reading today.</p>";
    });
  }
  var api = { mount: mount, read: read };
  if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHCryptoNetwork = api;
})(typeof window !== "undefined" ? window : globalThis);
