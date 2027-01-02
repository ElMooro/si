/* jh-liquidity-turn.js - the liquidity turn signal on liquidity.html (Khalid, 2027-01-02, with two photos of his own chart:
   "Use this metric to predict us liquidity trend reversal in my system").   jh-reskin-skip

   Reads data/liquidity-turn.json (engine justhodl-liquidity-history, daily): one divided by the 10-year top-quality corporate
   bond yield (FRED HQMCB10YRP), monthly, in Coppock, as his chart draws it; US liquidity to judge it by; every turn and its record.

   Draws, into <section id="liquidity-turn">:
     1. the read: rising, falling or turning, since when, and the month not out yet, marked as an estimate
     2. his line since 1985 with US liquidity (or Fed money, or the S&P 500) under it on the same dates, as values or year change
     3. the turns beside the chart, newest first, with what came after each
     4. 1998, 2008, 2019 and 2020; the record against luck and against other ways to read the same yields
   Nothing is drawn on top of a line: turns are the color of the line and the list beside it. Real data only: without the
   document the section says so. */
(function (root, factory) {
  var api = factory();
  if (typeof module === "object" && module.exports) module.exports = api;
  else root.JHLiqTurn = api;
}(typeof self !== "undefined" ? self : this, function () {
  "use strict";
  var VERSION = "1.0.1", DOC = "/data/liquidity-turn.json";
  var GREEN = "#39ff14", RED = "#ff1744", AMBER = "#ffb300", BLUE = "#4fc3f7", GREY = "#8a94a6", WHITE = "#e6edf3";
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
  var UNDER = [["liq", "US liquidity"], ["fed", "Fed money"], ["spx", "S&P 500"]];
  var RANGES = [["5Y", 5], ["10Y", 10], ["20Y", 20], ["All", 0]];
  var BANDS = [["1998-07", "1998-10"], ["2007-10", "2009-03"], ["2019-09", "2020-03"]];

  function num(v) { return typeof v === "number" && isFinite(v); }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function mon(m) { var p = String(m || "").split("-"); return p.length < 2 ? "" : MON[+p[1] - 1] + " " + p[0]; }
  function sg(v, d, tail) { return num(v) ? (v > 0 ? "+" : "") + v.toFixed(d) + (tail || "") : "not yet"; }
  function months(n) { return n + (n === 1 ? " month" : " months"); }
  function monthList(doc) {
    var p = doc.months_from.split("-"), y = +p[0], m = +p[1] - 1, out = [];
    for (var i = 0; i < doc.copp_line.length; i++) { out.push(y + "-" + (m < 9 ? "0" : "") + (m + 1)); if (++m > 11) { m = 0; y++; } }
    return out;
  }
  function tone(state) { return state === "rising" ? GREEN : state === "falling" ? RED : AMBER; }
  function earlyWords(e) { return e == null ? "missed it" : e > 0 ? months(e) + " early" : e < 0 ? months(-e) + " late" : "the same month"; }

  // ---------- the read ----------
  function readHTML(d) {
    var e = (d.estimate || [])[0], liq = d.liquidity || {};
    var tiles = [
      ["The line now", d.copp.toFixed(2), mon(d.as_of) + ", " + d.copp_before.toFixed(2) + " a month before", d.copp < d.copp_before ? RED : GREEN],
      [d.way === "down" ? "Falling since" : "Rising since", mon(d.since), "from a " + (d.way === "down" ? "high" : "low") + " of " + d.end_value.toFixed(1) + " in " + mon(d.end), tone(d.state)],
      ["Yield of top companies' 10-year bonds", d["yield"].toFixed(2) + "%", num(d.yield_year_ago) ? d.yield_year_ago.toFixed(2) + "% a year before" : "", WHITE]
    ];
    if (e) tiles.push([mon(e.month) + ", estimate", (e.copp > 0 ? "+" : "") + e.copp.toFixed(1), "from daily yields; the Treasury's figure isn't out yet", e.way === "down" ? RED : GREEN]);
    tiles.push(["US liquidity", num(liq.now) ? liq.now + " of 100" : "n/a", num(liq.six_months_ago) ? liq.six_months_ago + " six months before" : "", WHITE]);
    return '<div class="lt-read" style="border-left:4px solid ' + tone(d.state) + '"><div class="lt-word" style="color:' + tone(d.state) + '">' + esc(d.state.toUpperCase()) + '</div><div class="lt-lines">' +
      (d.say || []).map(function (l) { return "<p>" + esc(l) + "</p>"; }).join("") + '</div></div><div class="lt-tiles">' +
      tiles.map(function (t) { return '<div class="lt-tile"><div class="lt-tl">' + esc(t[0]) + '</div><div class="lt-tv" style="color:' + t[3] + '">' + esc(t[1]) + '</div><div class="lt-ts">' + esc(t[2]) + "</div></div>"; }).join("") + "</div>";
  }

  // ---------- the chart ----------
  function yearChange(v, pct) {
    return v.map(function (x, i) { var b = i >= 12 ? v[i - 12] : null; return !num(x) || !num(b) || (pct && !b) ? null : pct ? (x / b - 1) * 100 : x - b; });
  }
  /* the line in two colors: each month belongs to the way the rule had it with that month's figure, which came out a month later */
  function before(m) { var y = +m.slice(0, 4), n = +m.slice(5) - 1; if (!n) { n = 12; y--; } return y + "-" + (n < 10 ? "0" : "") + n; }
  function ways(doc, list) {
    var t = doc.turns || [], out = [], k = 0, now = t.length ? (t[0].way === "up" ? "down" : "up") : doc.way;
    for (var i = 0; i < list.length; i++) {
      while (k < t.length && before(t[k].known) <= list[i]) now = t[k++].way;
      out.push(now);
    }
    return out;
  }
  function option(doc, st, compact) {
    var L = monthList(doc), last = L[L.length - 1], from = st.range ? (+last.slice(0, 4) - st.range) + last.slice(4) : L[0];
    var yoy = st.view === "yoy", line = yoy ? yearChange(doc.copp_line, false) : doc.copp_line, w = ways(doc, L), up = [], dn = [];
    L.forEach(function (m, i) {
      if (m < from) return;
      var v = num(line[i]) ? Math.round(line[i] * 100) / 100 : null, same = w[i] === "up", d = m + "-01", joins = i + 1 < L.length && w[i + 1] !== w[i];
      up.push([d, same || joins ? v : null]); dn.push([d, !same || joins ? v : null]);
    });
    var key = { liq: "liq_line", fed: "fed_line", spx: "spx_line" }[st.under], raw = doc[key] || [], under = yoy ? yearChange(raw, st.under === "spx") : raw;
    var name = UNDER.filter(function (u) { return u[0] === st.under; })[0][1];
    var low = L.map(function (m, i) { return [m + "-01", num(under[i]) ? Math.round(under[i] * 100) / 100 : null]; }).filter(function (p) { return p[0].slice(0, 7) >= from; });
    var S = { type: "line", showSymbol: false, connectNulls: false, animation: false };
    function ser(o) { var r = {}; for (var a in S) r[a] = S[a]; for (var b in o) r[b] = o[b]; return r; }
    var band = { silent: true, itemStyle: { color: "rgba(138,148,166,0.13)" }, data: BANDS.filter(function (b) { return b[1] >= from; }).map(function (b) { return [{ xAxis: (b[0] < from ? from : b[0]) + "-01" }, { xAxis: b[1] + "-28" }]; }) };
    var zero = { silent: true, symbol: "none", lineStyle: { color: "#3a4352", type: "solid", width: 1 }, label: { show: false }, data: [{ yAxis: 0 }] };
    var est = [];
    if (!yoy && (doc.estimate || []).length) est = [[last + "-01", doc.copp]].concat(doc.estimate.map(function (e) { return [e.month + "-01", e.copp]; }));
    var ax = { type: "time", min: from + "-01", axisLine: { lineStyle: { color: "#333" } }, splitLine: { show: false } };
    var left = compact ? 44 : 56, right = compact ? 10 : 18;
    return {
      backgroundColor: "transparent", animation: false, textStyle: { color: WHITE, fontFamily: "system-ui, sans-serif" },
      grid: [{ left: left, right: right, top: 42, height: "43%" }, { left: left, right: right, top: "63%", bottom: 26 }],
      title: [{ text: "Your line" + (yoy ? ", change on a year" : ""), left: 0, top: 0, textStyle: { color: GREY, fontSize: 11, fontWeight: 600 } },
        { text: name + (yoy ? (st.under === "spx" ? ", % change on a year" : ", change on a year") : st.under === "spx" ? "" : ", rank in its own record (0 to 100)"), left: 0, top: "56.5%", textStyle: { color: GREY, fontSize: 11, fontWeight: 600 } }],
      axisPointer: { link: [{ xAxisIndex: "all" }], lineStyle: { color: "#556" } },
      tooltip: { trigger: "axis", backgroundColor: "#0b0f14", borderColor: "#2a3442", textStyle: { color: WHITE, fontSize: 12 }, confine: true,
        formatter: function (ps) {
          var d = ps[0].axisValue, k = typeof d === "number" ? new Date(d).toISOString().slice(0, 7) : String(d).slice(0, 7), i = L.indexOf(k), e = (doc.estimate || []).filter(function (q) { return q.month === k; })[0];
          if (e) return "<b>" + esc(mon(k)) + "</b><br>Your line, estimate: " + e.copp.toFixed(1) + "<br>Yield, estimate: " + e["yield"].toFixed(2) + "%";
          if (i < 0) return "";
          return "<b>" + esc(mon(k)) + "</b><br>Your line: " + (num(line[i]) ? line[i].toFixed(2) : "n/a") + " (" + (w[i] === "up" ? "rising" : "falling") + ")<br>Yield: " + (num(doc.yield_line[i]) ? doc.yield_line[i].toFixed(2) + "%" : "n/a") + "<br>" + esc(name) + ": " + (num(under[i]) ? under[i].toFixed(st.under === "spx" && !yoy ? 0 : 1) + (yoy && st.under === "spx" ? "%" : "") : "n/a");
        } },
      xAxis: [Object.assign({ gridIndex: 0, axisLabel: { show: false }, axisTick: { show: false } }, ax), Object.assign({ gridIndex: 1, axisLabel: { color: GREY, hideOverlap: true } }, ax)],
      yAxis: [{ gridIndex: 0, type: "value", scale: true, axisLabel: { color: GREY }, splitLine: { lineStyle: { color: "#151a22" } } },
        { gridIndex: 1, type: st.under === "spx" && !yoy && (!st.range || st.range > 10) ? "log" : "value", scale: true, min: st.under !== "spx" && !yoy ? 0 : st.under === "spx" && !yoy ? "dataMin" : null, max: st.under !== "spx" && !yoy ? 100 : null, interval: st.under !== "spx" && !yoy ? 50 : null, splitNumber: 3, axisLabel: { color: GREY, formatter: function (v) { return Math.abs(v) >= 1000 ? Math.round(v / 100) / 10 + "k" : Math.round(v); } }, splitLine: { lineStyle: { color: "#151a22" } } }],
      series: [
        ser({ name: "rising", data: up, lineStyle: { width: 2.2, color: GREEN }, itemStyle: { color: GREEN }, markArea: band, markLine: zero, z: 5 }),
        ser({ name: "falling", data: dn, lineStyle: { width: 2.2, color: RED }, itemStyle: { color: RED }, z: 5 }),
        ser({ name: "estimate", data: est, lineStyle: { width: 2, type: "dotted", color: AMBER }, itemStyle: { color: AMBER }, z: 4 }),
        ser({ name: name, xAxisIndex: 1, yAxisIndex: 1, data: low, lineStyle: { width: 2, color: st.under === "spx" ? WHITE : BLUE }, itemStyle: { color: st.under === "spx" ? WHITE : BLUE }, markArea: band, markLine: yoy ? zero : undefined })
      ]
    };
  }

  // ---------- lists ----------
  function cell(v, d, tail) { return '<td style="color:' + (!num(v) || (tail === " points" && Math.abs(v) < 2) ? GREY : v > 0 ? GREEN : v < 0 ? RED : WHITE) + '">' + sg(v, d, tail === " points" && Math.abs(v) === 1 ? " point" : tail) + "</td>"; }
  function turnsHTML(doc) {
    return '<table class="lt-t" data-jh-own-order data-jh-nosort data-jhx-off><thead><tr><th>Turn seen in</th><th>US liquidity, next 12 months</th><th>S&amp;P 500, next 12 months</th></tr></thead><tbody>' +
      (doc.turns || []).slice().reverse().map(function (t) {
        return '<tr><td><b style="color:' + (t.way === "up" ? GREEN : RED) + '">' + (t.way === "up" ? "Up" : "Down") + "</b> " + '<span class="lt-nw">' + esc(mon(t.known)) + "</span>" + '<div class="lt-ts">' + (t.way === "up" ? "low " : "high ") + t.end_value.toFixed(1) + " in " + esc(mon(t.end)) + "</div></td>" + cell(t.liq12, 0, " points") + cell((t.spx || [])[2], 1, "%") + "</tr>";
      }).join("") + "</tbody></table>";
  }
  function crisesHTML(doc) {
    return '<table class="lt-t lt-crs" data-jh-own-order data-jh-nosort data-jhx-off><thead><tr><th>Crisis</th><th>Your line said, as it began</th><th>US liquidity, next 6 months</th><th>Nearest turn of US liquidity</th></tr></thead><tbody>' +
      ((doc.test || {}).crises || []).map(function (c) {
        var t = c.liquidity_turn;
        return "<tr><td><b>" + esc(c.name) + '</b><div class="lt-ts">from ' + esc(c.what) + '</div></td><td data-l="Your line said"><b style="color:' + tone(c.said) + '">' + esc(c.said === "rising" ? "Rising: easier" : "Falling: tighter") + '</b><div class="lt-ts">since ' + esc(mon(c.since)) + "</div></td>" +
          cell(c.liquidity_after, 0, " points").replace("<td ", '<td data-l="US liquidity, next 6 months" ') + '<td data-l="Nearest turn of US liquidity">' + (t ? "Turned " + t.way + " in " + '<span class="lt-nw">' + esc(mon(t.month)) + "</span>" + '<div class="lt-ts">your line: ' + esc(earlyWords(t.early)) + "</div>" : "none within a year") + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function recordHTML(doc) {
    var T = doc.test || {}, rows = [T.line].concat(T.rivals || []).filter(Boolean);
    return '<table class="lt-t lt-rec" data-jh-own-order data-jh-nosort data-jhx-off><thead><tr><th>Way to read the yields</th><th>Turns caught in time</th><th>Luck would get</th><th>Right about the next 12 months, to 2010</th><th>since 2011</th><th>Says now</th></tr></thead><tbody>' +
      rows.map(function (r, i) {
        var a = r.all_all;
        return "<tr" + (i ? "" : ' class="lt-me"') + "><td>" + esc(r.name) + "</td><td><b>" + a.in_time + "</b> of " + a.n + "</td><td>" + a.luck.toFixed(1) + "</td><td>" + r.all_before.right12 + " of 100</td><td>" + r.all_since.right12 + ' of 100</td><td style="color:' + tone(r.now) + '">' + esc(r.now || "") + "</td></tr>";
      }).join("") + "</tbody></table>";
  }
  function plainHTML(doc) {
    var T = doc.test || {}, l = T.line, a = l.all_all, f = l.fed_all, fb = l.fed_before, fs = l.fed_since, s = T.stocks || {}, q = (T.rivals || []).filter(function (r) { return r.id === "quarter"; })[0];
    var p = ["US liquidity turned " + a.n + " times since 1986. Your line turned first " + a.early + " times, in the same month " + a.same + ", late " + a.late + ", and missed " + a.missed + ".",
      "Against Fed money alone it did better: " + f.in_time + " of " + f.n + " in time, where luck gets " + Math.round(f.luck) + ". Most of that is before 2011 (" + fb.in_time + " of " + fb.n + "); since then " + fs.in_time + " of " + fs.n + ", no better than luck."];
    if (q) p.push("The same line by quarters did best: " + q.all_all.in_time + " of " + q.all_all.n + " in time. It is the best of " + (T.rivals.length + 1) + " ways tried, and the best of many always looks better than it is: worth watching, not proven.");
    if (s.before && s.since) p.push("S&P 500 over the next 12 months, before dividends: " + s.before["12"].r + "% after months when your line was rising and " + s.before["12"].f + "% when falling, up to 2010; " + s.since["12"].r + "% and " + s.since["12"].f + "% since 2011. Luck gives a gap that wide " + s.all.luck_as_good + " times in 100.");
    p.push("That's why it stands here as information and carries no weight in Market regime or Final decisions. It never opens a buy that your Copp, dollar or crisis rules close.");
    return p.map(function (x) { return "<p>" + esc(x) + "</p>"; }).join("");
  }

  var CSS = [
    "#liquidity-turn{background:#000;color:#e6edf3;padding:18px 16px 8px;margin:0 0 14px;border-bottom:1px solid #1b2028;font:14px/1.5 system-ui,-apple-system,'Segoe UI',sans-serif;scroll-margin-top:60px}",
    "#liquidity-turn h2{font-size:20px;margin:0 0 4px;color:#fff;font-weight:700}#liquidity-turn h3{font-size:15px;margin:0 0 6px;color:#fff;font-weight:600}",
    "#liquidity-turn .lt-sub{color:#8a94a6;font-size:12px;margin:0 0 12px}#liquidity-turn .lt-sub a{color:#4fc3f7}",
    ".lt-read{background:#05070a;border:1px solid #1b2028;border-radius:10px;padding:12px 14px;margin:0 0 12px;display:flex;gap:16px;align-items:flex-start}",
    ".lt-word{font:800 30px/1.05 system-ui,sans-serif;letter-spacing:1px;min-width:150px}.lt-lines p{margin:0 0 6px;color:#d0d7de}",
    ".lt-tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:8px;margin:0 0 12px}.lt-tile{background:#05070a;border:1px solid #1b2028;border-radius:8px;padding:8px 10px}",
    ".lt-tl{color:#8a94a6;font-size:11px}.lt-tv{font:700 20px/1.2 'IBM Plex Mono',ui-monospace,monospace;margin:2px 0}.lt-ts{color:#8a94a6;font-size:11px;font-weight:400}",
    ".lt-two{display:grid;grid-template-columns:minmax(0,1fr) 360px;gap:14px;margin:0 0 14px}.lt-half{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:14px;margin:0 0 14px}",
    ".lt-card{background:#05070a;border:1px solid #1b2028;border-radius:10px;padding:12px;min-width:0}.lt-chart{width:100%;height:480px}.lt-list{height:490px;overflow:auto}.lt-wide{overflow-x:auto}",
    ".lt-bar{display:flex;flex-wrap:wrap;gap:6px;margin:0 0 8px;align-items:center}.lt-bar button{background:#0b0f14;color:#c9d1d9;border:1px solid #263040;border-radius:6px;padding:4px 9px;font:12px system-ui,sans-serif;cursor:pointer}",
    ".lt-bar button.on{background:#e6edf3;color:#000;border-color:#e6edf3;font-weight:700}.lt-bar i{width:1px;height:18px;background:#263040;margin:0 4px}",
    "#liquidity-turn .lt-t{border-collapse:collapse;width:100%;min-width:0;font:13px/1.45 system-ui,-apple-system,'Segoe UI',sans-serif}#liquidity-turn .lt-t th{color:#8a94a6;font:600 11px/1.35 system-ui,sans-serif;text-align:left;text-transform:none!important;letter-spacing:0;white-space:normal!important;padding:4px 10px 6px 0;vertical-align:bottom;position:sticky;top:0;background:#05070a}",
    ".lt-nw{white-space:nowrap}#liquidity-turn .lt-t td{padding:7px 10px 7px 0;border-top:1px solid #141a22;vertical-align:top;font-family:inherit;white-space:normal!important}#liquidity-turn details{margin:0 0 14px}#liquidity-turn summary{cursor:pointer;font-size:15px;font-weight:600;color:#fff}#liquidity-turn details[open] summary{margin:0 0 8px}",
    ".lt-crs td:first-child{min-width:112px}.lt-crs td:nth-child(2){min-width:96px}.lt-crs td:last-child{min-width:126px}#liquidity-turn .lt-rec{min-width:560px}.lt-me td{color:#fff;font-weight:600}.lt-plain p{margin:0 0 8px;color:#d0d7de}.lt-key{color:#8a94a6;font-size:12px;margin:6px 0 0}.lt-key b{font-weight:700}",
    "@media (max-width:1000px){.lt-two,.lt-half{grid-template-columns:minmax(0,1fr)}.lt-list{height:auto;max-height:340px}}",
    "@media (max-width:560px){#liquidity-turn{padding:14px 10px 6px}.lt-read{flex-direction:column;gap:6px}.lt-word{font-size:26px}.lt-tiles{grid-template-columns:repeat(2,minmax(0,1fr))}.lt-chart{height:420px}.lt-tv{font-size:17px}#liquidity-turn .lt-crs,#liquidity-turn .lt-crs tbody,#liquidity-turn .lt-crs tr,#liquidity-turn .lt-crs td{display:block;width:auto}#liquidity-turn .lt-crs thead{display:none}#liquidity-turn .lt-crs td{border:0;padding:2px 0}#liquidity-turn .lt-crs tr{border-top:1px solid #141a22;padding:8px 0}.lt-crs td[data-l]:before{content:attr(data-l) ': ';color:#8a94a6;font-size:12px}}"
  ].join("\n");

  function buttons(g, items, on) { return items.map(function (it) { return '<button type="button" data-' + g + '="' + it[1] + '"' + (String(it[1]) === String(on) ? ' class="on"' : "") + ">" + esc(it[0]) + "</button>"; }).join(""); }
  function html(doc, st) {
    return '<h2>Liquidity turn signal</h2><p class="lt-sub">Your line: one divided by the 10-year yield of top-quality US company bonds (FRED HQMCB10YRP), monthly, in Coppock. Up says easier money ahead, down says tighter. Newest month ' + esc(mon(doc.as_of)) + '. <a href="' + esc((doc.line || {}).chart) + '">Open it on the chart</a></p>' +
      '<div id="lt-read" data-jh-key="liquidity-turn/read">' + readHTML(doc) + "</div>" +
      '<div class="lt-two"><div class="lt-card" data-jh-key="liquidity-turn/chart"><h3>Your line, and US liquidity under it</h3><div class="lt-bar" id="lt-bar">' + buttons("view", [["Value", "value"], ["Year change", "yoy"]], st.view) + "<i></i>" + buttons("under", UNDER.map(function (u) { return [u[1], u[0]]; }), st.under) + "<i></i>" + buttons("range", RANGES, st.range) +
      '</div><div class="lt-chart" id="lt-chart"></div><p class="lt-key"><b style="color:' + GREEN + '">Green</b> while rising, <b style="color:' + RED + '">red</b> while falling, <b style="color:' + AMBER + '">dotted</b> for the estimate of a month not out yet. Grey bands: 1998, 2008 and 2019 to 2020.</p></div>' +
      '<div class="lt-card" data-jh-key="liquidity-turn/turns"><h3>Every turn, newest first</h3><div class="lt-list" id="lt-turns">' + turnsHTML(doc) + "</div></div></div>" +
      '<div class="lt-half"><div class="lt-card" data-jh-key="liquidity-turn/crises"><h3>In the three crises</h3><div class="lt-wide" id="lt-crises">' + crisesHTML(doc) + "</div></div>" +
      '<div class="lt-card" data-jh-key="liquidity-turn/record"><h3>Does it lead US liquidity?</h3><div class="lt-plain" id="lt-plain">' + plainHTML(doc) + "</div></div></div>" +
      '<details class="lt-card" data-jh-key="liquidity-turn/rivals"><summary>Against other ways to read the same yields, and the rules</summary><div class="lt-wide" id="lt-record">' + recordHTML(doc) + '</div><p class="lt-key">' + esc([doc.rule.turn, doc.rule.liquidity, doc.rule.early, doc.rule.luck].join(" ")) + "</p></details>";
  }

  function mount(el, doc) {
    var st = { view: "value", under: "liq", range: 0 }, d = el.ownerDocument, w = d.defaultView, chart = null;
    el.innerHTML = "<style>" + CSS + "</style>" + html(doc, st);
    var host = d.getElementById("lt-chart");
    host.__jhcm = true;                                     // it has its own Value and Year change buttons
    function draw() { if (chart) chart.setOption(option(doc, st, w.innerWidth < 700), true); }
    (function start(n) {
      if (w.echarts) { chart = w.echarts.init(host, null, { renderer: "canvas" }); draw(); el.setAttribute("data-lt-ready", "1"); return; }
      if (n > 60) { host.innerHTML = '<p class="lt-sub">The chart library did not load. The figures on this page are complete without it.</p>'; el.setAttribute("data-lt-ready", "nochart"); return; }
      w.setTimeout(function () { start(n + 1); }, 250);
    }(0));
    d.getElementById("lt-bar").addEventListener("click", function (e) {
      var b = e.target.closest ? e.target.closest("button") : null;
      if (!b) return;
      ["view", "under", "range"].forEach(function (g) {
        var v = b.getAttribute("data-" + g);
        if (v == null) return;
        st[g] = g === "range" ? +v : v;
        [].forEach.call(d.querySelectorAll("#lt-bar [data-" + g + "]"), function (x) { x.className = x === b ? "on" : ""; });
      });
      draw();
    });
    var t = null;
    w.addEventListener("resize", function () { w.clearTimeout(t); t = w.setTimeout(function () { if (chart) { chart.resize(); draw(); } }, 150); });
    settle(el, d, w);
  }

  // The blocks above it fill in late. It stands right after the page's own net liquidity, before the watchlists' long panel, and a link to
  // it (GO LIQTURN) keeps it in view until the page has settled or he scrolls himself.
  function settle(el, d, w) {
    var hold = w.location.hash === "#liquidity-turn", n = 0, off = function () { hold = false; };
    ["wheel", "touchstart", "pointerdown", "keydown"].forEach(function (k) { w.addEventListener(k, off, { passive: true, once: true }); });
    w.addEventListener("hashchange", function () { if (w.location.hash === "#liquidity-turn") { hold = true; if (n > 50) { n = 30; tick(); } } });
    function tick() {
      var we = d.getElementById("jh-we");
      if (we && el.compareDocumentPosition(we) & 2 && !we.contains(el)) { el.parentNode.insertBefore(we, el.nextSibling); we.style.margin = "14px auto"; we.style.maxWidth = "min(1400px, calc(100% - 32px))"; }
      var nav = d.querySelector("nav.nav,body>nav,.topnav"), box = nav && nav.getBoundingClientRect();
      if (box && /sticky|fixed/.test(w.getComputedStyle(nav).position) && box.width > w.innerWidth * 0.8 && box.height < 200) el.style.scrollMarginTop = Math.round(box.height + 4) + "px";   // the menu takes three rows on a phone
      if (hold) { var gap = parseFloat(w.getComputedStyle(el).scrollMarginTop) || 0; if (Math.abs(el.getBoundingClientRect().top - gap) > 3) el.scrollIntoView({ behavior: "instant", block: "start" }); }
      if (++n < 50) w.setTimeout(tick, 300);
    }
    tick();
  }

  function boot() {
    var el = document.getElementById("liquidity-turn");
    if (!el) return;
    fetch(DOC).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }).then(function (doc) {
      if (!doc || doc.contract !== "liquidity-turn.v1") throw new Error("contract");
      mount(el, doc);
    }).catch(function () {
      el.innerHTML = "<style>" + CSS + '</style><h2>Liquidity turn signal</h2><p class="lt-sub">Its figures could not be read just now. They are made once a day, at 8:35 AM Chicago time.</p>';
      el.setAttribute("data-lt-ready", "none");
    });
  }
  if (typeof document !== "undefined") { if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", boot); else boot(); }
  return { VERSION: VERSION, DOC: DOC, monthList: monthList, ways: ways, option: option, yearChange: yearChange, readHTML: readHTML, turnsHTML: turnsHTML, crisesHTML: crisesHTML, recordHTML: recordHTML, plainHTML: plainHTML, html: html };
}));
