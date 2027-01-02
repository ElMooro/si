/* jh-ether-desk.js 1.0.0 - ether-desk.html: data/ether-desk.json, written once a day by justhodl-crypto-markets. Khalid, 2026-12-31 21:14 UTC: "The next big gap i think my system need
   coverage on is crypto tool. My system barely have any crypto tool". jh-reskin-skip */
(function (root) {
  "use strict";
  var K = root.JHC || (typeof require !== "undefined" ? require("./jh-crypto-kit.js") : null), pct = K.pct, esc = K.esc, sg = K.sg, big = K.big, num = K.num;
  function eth(v) { return v == null ? "–" : v >= 1e6 ? (v / 1e6).toFixed(v >= 1e8 ? 1 : 2) + "M" : v >= 1e4 ? Math.round(v / 1e3) + "K" : num(v); }
  function pts(v) { return v == null ? "" : (v > 0 ? "+" : "−") + Math.abs(v).toFixed(1) + " points in a year"; }
  function read(j) {
    var n = j.now;
    return "<b>One Ether buys " + n.ratio.toFixed(4) + " Bitcoin, " + pct(n.ratio_y, 0, true) + " in a year and " + pct(n.ratio / n.ratio_high[0] - 1, 0) + " from its best in " + n.ratio_high[1].slice(0, 4) + ".</b><ul>" +
      (n.staked != null ? "<li><b>Staking:</b> " + pct(n.staked / 100, 0) + " of all Ether is locked up and earns " + (n.apr || 0).toFixed(1) + "% a year" + (n.entry != null && n.exit != null ? "; " + eth(n.entry) + " Ether waits to get in and " + eth(n.exit) + " to get out" : "") + ".</li>" : "") +
      (n.supply_y != null ? "<li><b>Supply:</b> " + (n.supply_y > 0 ? "growing " : "shrinking ") + pct(Math.abs(n.supply_y), 1) + " a year, so it is " + (n.supply_y > 0 ? "not " : "") + "getting scarcer.</li>" : "") +
      "<li><b>Price against what holders paid:</b> " + n.mvrv.toFixed(2) + " times" + (n.mvrv < 1 ? ", so the average holder is losing" : "") + ". " + pct(n.exchanges / 100, 0) + " of the coins sit on exchanges.</li></ul>";
  }
  function mount(win) {
    return K.page(win, "/data/ether-desk.json", "data-eth-ready", function (j, $) {
      $("x-read").innerHTML = read(j); var n = j.now, s = j.series;
      $("x-tiles").innerHTML = K.tiles([["Ether", K.price(j.price), ""], ["In Bitcoin", n.ratio.toFixed(4), sg(n.ratio_y, 0) + " in a year"], ["Staked", n.staked == null ? "–" : n.staked.toFixed(1) + "%", pts(n.staked_y)], ["Staking pays", n.apr == null ? "–" : n.apr.toFixed(2) + "%", "a year, in Ether"], ["Supply, a year", n.supply_y == null ? "–" : pct(n.supply_y, 2, true), eth(n.supply) + " coins"], ["People using it", eth(n.active), sg(n.active_y, 0) + " in a year"], ["On exchanges", n.exchanges.toFixed(1) + "%", pts(n.exchanges_y)], ["Money on layer 2s", big(n.l2_tvl), j.l2.length + " networks"]]);
      K.line($("x-ratio"), { series: [{ id: "ratio", name: "Bitcoin for one Ether", color: K.COL.eth, d: s.ratio.d, v: s.ratio.v }], log: true, year: true, fall: true, fmt: function (v) { return v.toFixed(v < .1 ? 3 : 2); } });
      var L = function (el, k, name, o) { if (!s[k] || s[k].d.length < 3) { el.innerHTML = "<p class='jc-note'>No record.</p>"; return; } K.line(el, Object.assign({ series: [{ id: k, name: name, color: K.COL.eth, d: s[k].d, v: s[k].v, diff: o && o.diff }], year: true }, o || {})); };
      var P = function (v) { return v.toFixed(1) + "%"; };
      K.pick($("x-sv"), [["staked", "Share staked"], ["apr", "What it pays"], ["entry", "Waiting to get in"], ["exit", "Waiting to get out"]], "staked", function (k) { L($("x-stake"), k, { staked: "Share of all Ether staked", apr: "Yearly yield", entry: "Ether waiting to be staked", exit: "Ether waiting to leave" }[k], k === "staked" || k === "apr" ? { fmt: P, diff: 1 } : { fmt: eth, year: false, zero: true }); });
      K.pick($("x-nv"), [["supply", "Supply"], ["active", "People using it"], ["fees", "Fees a day"], ["exchanges", "On exchanges"], ["mvrv", "Price against what holders paid"]], "active", function (k) { L($("x-net"), k, { supply: "Ether there is", active: "Active addresses a day", fees: "Fees paid a day", exchanges: "Share of coins on exchanges", mvrv: "Market value over what holders paid" }[k], { supply: { fmt: eth }, active: { fmt: eth, log: true }, fees: { fmt: function (v) { return big(v); }, log: true }, exchanges: { fmt: P, diff: 1 }, mvrv: { fmt: function (v) { return v.toFixed(1); }, refs: [{ v: 1, name: "What holders paid" }] } }[k]); });
      function ch(v) { return v == null ? "" : " <small>" + (v > 3 ? "over +300%" : pct(v, 0, true)) + "</small>"; }
      K.table($("x-l2"), [{ k: "n", h: "Network", l: 1, f: function (r) { return esc(r.n); } }].concat([["tvl", "Money on it", 1], ["stables", "Stablecoins", 1], ["users", "Users<br>a day", 0], ["fees", "Fees<br>a day", 1], ["tx", "Transactions<br>a day", 0]].map(function (x) { return { k: x[0], h: x[1], tip: "Small figure: change in a month", s: function (r) { return r[x[0]]; }, f: function (r) { return r[x[0]] == null ? "<span class='mut'>–</span>" : (x[2] ? big(r[x[0]]) : eth(r[x[0]])) + ch(r[x[0] + "_m"]); } }; })).concat([{ k: "c", h: "Cost of one<br>transaction", s: function (r) { return r.cost; }, f: function (r) { return r.cost == null ? "–" : r.cost < .001 ? "under $0.001" : "$" + r.cost.toFixed(3); } }]), j.l2, { sort: "tvl", id: "x-l2-t" });
      $("x-test-r").innerHTML = K.tested(j.tests); K.tests($("x-test"), j.tests, "90", { id: "x-test-t" });
    });
  }
  var api = { mount: mount, read: read, eth: eth };
  if (typeof module !== "undefined" && module.exports) module.exports = api; root.JHEtherDesk = api;
})(typeof window !== "undefined" ? window : globalThis);
