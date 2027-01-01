/* jh-launcher.js 1.0.1 - the launcher: twelve big cards, each with its icon over a dimmed peek of that tool's own data. jh-reskin-skip
   Khalid, 2027-01-01, with a photo of a charting app's new tab: "here is an idea of future design improvements", then "Build that one page" and "put in
   an icon for it under go icon so that i can just access whatever i feel like. But make aure this one only have the biggest features so.this way it
   justify its spot and it has a unique purpose". So: twelve cards, never one for every tool; a new card takes another one's place.
   Nothing is computed for this page. Each peek is drawn from a document that the tool already has, read when its card comes into view. */
(function (root) {
  "use strict";
  var DATA = "/data/", MON = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(" "), DAY = "Sun Mon Tue Wed Thu Fri Sat".split(" ");
  var UP = [34, 190, 120], DN = [242, 70, 84], FLAT = [52, 58, 72], TX = "#e8ebf1", TX2 = "#a6acb8", LINE = "#262b36";
  var F = "Inter,system-ui,sans-serif";
  /* icons the tool categories do not have; the others come from jh-tool-cats.js, so a tool has the same icon and color here and under GO */
  var OWN = {
    best: '<path d="M7 4h10v4.500a5 5 0 0 1-10 0z"/><path d="M7 5.500H3.800c0 3 1.200 4.800 3.600 5.200M17 5.500h3.200c0 3-1.200 4.800-3.600 5.200"/><path d="M12 13.500v3.500M8.500 20.500h7M9.700 20.500c0-2 .9-3.500 2.300-3.500s2.300 1.500 2.300 3.500"/>',
    tiles: '<rect x="3.500" y="3.500" width="9" height="10" rx="1.300"/><rect x="15" y="3.500" width="5.500" height="5" rx="1.300"/><rect x="15" y="11" width="5.500" height="9.500" rx="1.300"/><rect x="3.500" y="16" width="9" height="4.500" rx="1.300"/>',
    flows: '<path d="M7.500 20V5M7.500 5L3.800 8.700M7.500 5l3.700 3.700"/><path d="M16.500 4v15M16.500 19l-3.700-3.700M16.500 19l3.700-3.700"/>',
    cal: '<rect x="3.500" y="5" width="17" height="15.500" rx="2.500"/><path d="M3.500 9.800h17M8 3v4M16 3v4"/><path d="M7.500 13.300h2M11 13.300h2M14.500 13.300h2M7.500 16.800h2M11 16.800h2"/>',
    news: '<path d="M4 5h12.500v13a2 2 0 0 0 2 2H6a2 2 0 0 1-2-2z"/><path d="M16.500 9H20v9a2 2 0 0 1-2 2M7 8.500h6.500v3.500H7zM7 15h6.500M7 17.500h4"/>'
  };
  /* the twelve, in the order he reaches for them: what to buy and when, what is moving, then the desks. `cat` = the icon and color of that tool under GO. */
  var CARDS = [
    { id: "best", name: "Best trades", href: "/best-trades.html", own: "best", rgb: "253,216,93", doc: "best-trades.json" },
    { id: "risk", name: "Risk on, risk off", href: "/risk-on-off.html", cat: "t-onoff", doc: "risk-on-off.json" },
    { id: "hot", name: "What's hot", href: "/whats-hot.html", cat: "t-hot", doc: "whats-hot.json" },
    { id: "map", name: "S&P 500 heat map", href: "/market-map.html", own: "tiles", rgb: "255,86,102", doc: "market-map.json", every: 5 },
    { id: "compare", name: "Compare graphs", href: "/compare-graphs.html", cat: "t-compare", doc: "best-trades.json" },
    { id: "screen", name: "Stock screener", href: "/indicator-screener.html", cat: "t-screen", doc: "market-map.json", every: 5 },
    { id: "flows", name: "Money in and out", href: "/institutional-money.html?tab=flows", own: "flows", rgb: "62,214,190", doc: "whats-hot.json" },
    { id: "crypto", name: "Crypto", href: "/crypto-desk.html", cat: "t-crypto", doc: "crypto-desk.json" },
    { id: "yields", name: "Yield curves", href: "/world-curves.html", cat: "t-curves", doc: "moves/yields.json" },
    { id: "repo", name: "Repo and the Fed", href: "/repo.html", cat: "t-repo", doc: "moves/fedrepo.json" },
    { id: "cal", name: "Calendar", href: "/market-calendar.html", own: "cal", rgb: "255,196,70", doc: "week" },
    { id: "news", name: "News flow", href: "/news-flow.html", own: "news", rgb: "255,145,77", doc: "finviz-news.json" }
  ];

  /* ------------------------------------------------------------------ words and numbers */
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function ok(v) { return typeof v === "number" && isFinite(v); }
  function pct(v, d) { if (!ok(v)) return "–"; var t = Math.abs(v).toFixed(d == null ? 1 : d); return (+t === 0 ? "" : v < 0 ? "−" : "+") + t + "%"; }
  function cash(v) { if (!ok(v)) return "–"; var a = Math.abs(v), t = a >= 9.995e8 ? (a / 1e9).toFixed(1) + "B" : Math.round(a / 1e6) + "M"; return (v < 0 ? "−" : "+") + "$" + t; }
  function day(s) { return /^\d{4}-\d\d-\d\d/.test(s || "") ? MON[+s.slice(5, 7) - 1] + " " + (+s.slice(8, 10)) : ""; }
  function iso(d) { return d.getFullYear() + "-" + ("0" + (d.getMonth() + 1)).slice(-2) + "-" + ("0" + d.getDate()).slice(-2); }
  function plus(s, n) { var d = new Date(s + "T12:00:00Z"); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); }
  function monday(s) { var w = new Date(s + "T12:00:00Z").getUTCDay(); return plus(s, w ? 1 - w : -6); }
  function mix(v, full) { if (!ok(v)) return "rgb(" + FLAT.join(",") + ")"; var t = Math.min(1, Math.abs(v) / full), c = v >= 0 ? UP : DN; t = t ? 0.18 + 0.82 * t : 0; return "rgb(" + FLAT.map(function (a, i) { return Math.round(a + (c[i] - a) * t); }).join(",") + ")"; }
  function sign(v) { return !ok(v) || v === 0 ? TX2 : v > 0 ? "rgb(" + UP.join(",") + ")" : "rgb(" + DN.join(",") + ")"; }
  function short(s) { return String(s || "").replace(/,? (Common Stock|Class [A-C]|ETF|Inc|Incorporated|Corporation|Corp|Company|Ltd|plc)\.?/gi, "").trim(); }

  /* the releases that count for a US reader, soonest first; at = the moment in milliseconds */
  function events(docs, now) {
    var out = [];
    docs.forEach(function (d) {
      if (!d || !d.rows) return; var c = {}; d.cols.forEach(function (k, i) { c[k] = i; });
      d.rows.forEach(function (r) { if (r[c.country] !== "US" || r[c.importance] < 2 || /speculative net/i.test(r[c.event])) return; var at = Date.parse(r[c.date] + "T" + (r[c.time_utc] || "00:00") + ":00Z"); if (at) out.push({ at: at, name: String(r[c.event]).replace(/\s*\([^)]*\)\s*$/, ""), big: r[c.importance] >= 3 }); });
    });
    out.sort(function (a, b) { return a.at - b.at || b.big - a.big; });
    return now == null ? out : out.filter(function (e) { return e.at > now; });
  }
  function when(ms) { var d = new Date(ms), h = d.getHours(), m = ("0" + d.getMinutes()).slice(-2); return DAY[d.getDay()] + " " + (h % 12 || 12) + ":" + m + (h < 12 ? " AM" : " PM"); }

  /* one short line under each name, and under it the day it is from: never over the peek, whose newest figures stand in that corner. Each says only what its document says. */
  var SAY = {
    best: function (d) { var n = (d.picks || []).map(function (p) { return p.t; }); return [(d.market || {}).action === "wait" ? "Don't buy yet, " + n.length + " names ready" : n.length ? n.slice(0, 4).join(", ") : "No pick today", d.as_of]; },
    risk: function (d) { var c = d.call; return [(c.state === "on" ? "On" : "Off") + " since " + day(c.since) + ", " + c.on + " of " + c.of + " metrics on", d.as_of]; },
    hot: function (d) { var t = d.hot.themes[0], s = d.hot.stocks[0]; return [t.name + " and " + s.t + " lead", d.as_of]; },
    map: function (d) { var b = d.breadth; return [pct(b.mcap_weighted_chg, 2) + ", " + b.advancers + " up, " + b.decliners + " down", (d.live && d.live.session) || d.as_of_session]; },
    compare: function (d) { return [["S&P 500"].concat(lines(d).slice(1).map(function (l) { return l.t; })).join(", "), d.as_of]; },
    screen: function (d) { var r = strongest(d); return ["3-month leaders: " + r.slice(0, 3).map(function (x) { return x.t; }).join(", "), (d.live && d.live.session) || d.as_of_session]; },
    flows: function (d) { var w = d.flows.etfs.w; return [w.in[0].t + " " + cash(w.in[0].flow) + ", " + w.out[0].t + " " + cash(w.out[0].flow), d.flows.as_of]; },
    crypto: function (d) { var b = d.big[0]; return [b.n + " $" + Math.round(b.p).toLocaleString("en-US") + ", " + pct(100 * b.d1), d.as_of]; },
    yields: function (d) { var c = d.curve, at = function (k) { return c.now[c.k.indexOf(k)]; }; return ["2-year " + at("2Y").toFixed(2) + "%, 10-year " + at("10Y").toFixed(2) + "%", d.d]; },
    repo: function (d) { return ["SOFR " + d.rate.toFixed(2) + "%, " + (d.spike ? "a spike" : "no spike"), d.d]; },
    cal: function (d) { var n = events(d.weeks, d.now)[0]; return [n ? n.name + ", " + when(n.at) : "No big release left this week", null]; },
    news: function (d) { var t = (d.top_tickers || [])[0]; return [t ? t.ticker + " leads with " + t.n + " headlines" : (d.news || []).length + " headlines", String(d.generated_at || "").slice(0, 10)]; }
  };
  function strongest(d) { return d.tiles.filter(function (t) { return ok(t.m3); }).sort(function (a, b) { return b.m3 - a.m3; }); }
  /* S&P 500 and the two picks furthest from each other over the same days, each from 0 */
  function lines(d) {
    var n = (d.benchmark.spark || []).length, L = [{ t: "S&P 500", v: d.benchmark.spark || [] }].concat((d.picks || []).filter(function (p) { return p.spark && p.spark.length === n; }).map(function (p) { return { t: p.t, v: p.spark }; }));
    L.forEach(function (l) { var a = l.v[0]; l.p = l.v.map(function (x) { return 100 * (x / a - 1); }); l.last = l.p[l.p.length - 1]; });
    var r = L.slice(1).sort(function (a, b) { return b.last - a.last; });
    return [L[0]].concat(r.length > 2 ? [r[0], r[r.length - 1]] : r);
  }

  /* boxes whose areas follow the sizes, as square as they can be (Bruls, Huizing, van Wijk) */
  function squares(list, x, y, w, h) {
    var sum = list.reduce(function (s, a) { return s + a.s; }, 0), k = sum ? w * h / sum : 0, out = [], i = 0;
    var bad = function (row, side) { var s = 0, hi = 0, lo = Infinity; row.forEach(function (r) { var a = r.s * k; s += a; if (a > hi) hi = a; if (a < lo) lo = a; }); return Math.max(side * side * hi / (s * s), s * s / (side * side * lo)); };
    while (i < list.length && w > 0.5 && h > 0.5) {
      var side = Math.min(w, h), row = [list[i++]];
      while (i < list.length && bad(row.concat([list[i]]), side) <= bad(row, side)) row.push(list[i++]);
      var area = row.reduce(function (s, r) { return s + r.s * k; }, 0), thick = area / side, at = 0;
      row.forEach(function (r) { var len = r.s * k / thick; out.push(w >= h ? { o: r.o, x: x, y: y + at, w: thick, h: len } : { o: r.o, x: x + at, y: y, w: len, h: thick }); at += len; });
      if (w >= h) { x += thick; w -= thick; } else { y += thick; h -= thick; }
    }
    return out;
  }

  /* ------------------------------------------------------------------ the peeks. c = canvas context, w and h in page pixels */
  function word(c, s, x, y, size, color, align, weight) { c.font = (weight || 600) + " " + size + "px " + F; c.fillStyle = color || TX; c.textAlign = align || "left"; c.textBaseline = "middle"; c.fillText(s, x, y); }
  function fit(c, s, max) { if (c.measureText(s).width <= max) return s; while (s.length > 1 && c.measureText(s + "…").width > max) s = s.slice(0, -1); return s.trim() + "…"; }
  function bar(c, x, y, w, h, color) { c.fillStyle = color; var r = Math.min(3, h / 2, Math.abs(w) / 2); c.beginPath(); if (c.roundRect) c.roundRect(w < 0 ? x + w : x, y, Math.abs(w), h, r); else c.rect(w < 0 ? x + w : x, y, Math.abs(w), h); c.fill(); }
  function path(c, v, X, Y) { c.beginPath(); var on = false; v.forEach(function (a, i) { if (!ok(a)) { on = false; return; } if (on) c.lineTo(X(i), Y(a)); else { c.moveTo(X(i), Y(a)); on = true; } }); }
  function span(all) { var lo = Infinity, hi = -Infinity; all.forEach(function (v) { if (ok(v)) { if (v < lo) lo = v; if (v > hi) hi = v; } }); var p = (hi - lo || 1) * 0.1; return [lo - p, hi + p]; }
  function rows(h, want) { var n = Math.max(3, Math.min(want, Math.floor((h - 14) / 25))), s = (h - 14) / n; return { n: n, y: function (i) { return 7 + s * (i + 0.5); } }; }

  var DRAW = {
    best: function (c, w, h, d) {
      var p = d.picks || [], all = [].concat.apply([], p.map(function (x) { return [x.bad_3m, x.good_3m]; })), m = Math.max.apply(null, all.map(Math.abs).concat([0.01])), s = h / Math.max(1, p.length), mid = w * 0.56, half = w * 0.38;
      c.strokeStyle = LINE; c.beginPath(); c.moveTo(mid, 8); c.lineTo(mid, h - 8); c.stroke();
      p.forEach(function (x, i) { var y = s * (i + 0.5); word(c, x.t, 14, y, 15, TX, "left", 700); bar(c, mid, y - 6, half * x.bad_3m / m, 12, "rgba(" + DN + ",.75)"); bar(c, mid, y - 6, half * x.good_3m / m, 12, "rgba(" + UP + ",.75)"); bar(c, mid + half * x.exp_3m / m - 1.5, y - 10, 3, 20, "#fff"); });
    },
    risk: function (c, w, h, d) {
      var v = d.metrics.filter(function (m) { return m.votes; }), per = Math.ceil(v.length / 2), g = 5, b = (w - 24 - g * (per - 1)) / per, t = Math.min(b, h * 0.22);
      v.slice().sort(function (a, b) { return b.vote - a.vote; }).forEach(function (m, i) { bar(c, 12 + (i % per) * (b + g), 12 + Math.floor(i / per) * (t + g), b, t, m.vote > 0 ? "rgb(" + UP + ")" : m.vote < 0 ? "rgb(" + DN + ")" : "rgb(" + FLAT + ")"); });
      var n = Math.min(120, d.months.score.length), S = d.months.score.slice(-n), on = d.months.on.slice(-n), top = 12 + 2 * (t + g) + 8, H = h - top - 8, z = top + H / 2, q = w / n;
      S.forEach(function (a, i) { var k = H / 2 * Math.max(-1, Math.min(1, a || 0)); c.fillStyle = on[i] ? "rgba(" + UP + ",.8)" : "rgba(" + DN + ",.8)"; c.fillRect(i * q, k >= 0 ? z - k : z, Math.max(1, q - 1), Math.max(1, Math.abs(k))); });
    },
    hot: function (c, w, h, d) {
      var R = rows(h, 8), half = w / 2, sc = function (x) { return Math.max(0.05, (x - 50) / 50); };
      d.hot.themes.slice(0, R.n).forEach(function (r, i) { var y = R.y(i); bar(c, 10, y - 9, (half - 46) * sc(r.heat), 18, "rgba(255," + Math.round(190 - 120 * sc(r.heat)) + ",50,.62)"); c.font = "600 12px " + F; word(c, fit(c, r.name, half - 56), 16, y, 12, "#fff"); });
      d.hot.stocks.slice(0, R.n).forEach(function (r, i) { var y = R.y(i); if (w < 240) { word(c, r.t, w - 10, y, 12.5, sign(r.w), "right", 700); return; } word(c, r.t, half + 44, y, 13.5, TX, "left", 700); word(c, pct(r.w), w - 12, y, 13, sign(r.w), "right"); });
    },
    map: function (c, w, h, d) {
      var by = {}; d.tiles.forEach(function (t) { if (t.mc > 0) (by[t.s] = by[t.s] || { s: 0, l: [] }).l.push({ s: t.mc, o: t }); });
      var secs = Object.keys(by).map(function (k) { by[k].l.sort(function (a, b) { return b.s - a.s; }); by[k].s = by[k].l.reduce(function (s, a) { return s + a.s; }, 0); return { s: by[k].s, o: by[k] }; }).sort(function (a, b) { return b.s - a.s; });
      squares(secs, 0, 0, w, h).forEach(function (b) {
        squares(b.o.l, b.x + 1, b.y + 1, b.w - 2, b.h - 2).forEach(function (t) {
          c.fillStyle = mix(t.o.c, 3); c.fillRect(t.x, t.y, Math.max(0.5, t.w - 1), Math.max(0.5, t.h - 1));
          if (t.w > 34 && t.h > 18) word(c, t.o.t, t.x + t.w / 2, t.y + t.h / 2, Math.min(18, Math.max(10, t.w / 4.2)), "#fff", "center", 700);
        });
      });
    },
    compare: function (c, w, h, d) {
      var L = lines(d), Z = span([].concat.apply([0], L.map(function (l) { return l.p; }))), n = L[0].p.length, right = 62, X = function (i) { return 8 + (w - right - 8) * i / (n - 1); }, Y = function (v) { return h - 10 - (h - 20) * (v - Z[0]) / (Z[1] - Z[0]); }, C = ["#ffffff", "#5ca0ff", "#ffb020"], used = [];
      c.setLineDash([3, 4]); c.strokeStyle = "#4a5263"; c.beginPath(); c.moveTo(8, Y(0)); c.lineTo(w - right, Y(0)); c.stroke(); c.setLineDash([]);
      L.forEach(function (l, i) { c.strokeStyle = C[i]; c.lineWidth = 2.4; path(c, l.p, X, Y); c.stroke(); });
      L.map(function (l, i) { return { y: Y(l.last), t: i ? l.t : "S&P", p: l.last, c: C[i] }; }).sort(function (a, b) { return a.y - b.y; }).forEach(function (q) { var y = Math.max(q.y, used.length ? used[used.length - 1] + 26 : 12); used.push(y); word(c, q.t, w - right + 6, y - 6, 11.5, q.c, "left", 700); word(c, pct(q.p), w - right + 6, y + 7, 11.5, TX2); });
      c.lineWidth = 1;
    },
    screen: function (c, w, h, d) {
      var R = rows(h, 8), r = strongest(d).slice(0, R.n), at = [0.44, 0.63, 0.82, 1].map(function (a) { return a * (w - 12); });
      r.forEach(function (t, i) { var y = R.y(i); if (i % 2) { c.fillStyle = "rgba(255,255,255,.035)"; c.fillRect(0, y - 12, w, 24); } word(c, t.t, 14, y, 13.5, TX, "left", 700); [t.c, t.m1, t.m3, t.y1].forEach(function (v, k) { if (w < 240 && k < 2) return; word(c, pct(v, Math.abs(v) >= 100 ? 0 : 1), at[k], y, 12, sign(v), "right"); }); });
    },
    flows: function (c, w, h, d) {
      var R = rows(h, 8), f = d.flows.etfs.w, m = Math.max(Math.abs(f.in[0].flow), Math.abs(f.out[0].flow)), mid = w / 2, L = mid - 56;
      f.in.slice(0, R.n).forEach(function (r, i) { var y = R.y(i); bar(c, mid + 4, y - 7, L * Math.abs(r.flow) / m, 14, "rgba(" + UP + ",.7)"); word(c, r.t, w - 8, y, 12, TX, "right", 700); });
      f.out.slice(0, R.n).forEach(function (r, i) { var y = R.y(i); bar(c, mid - 4, y - 7, -L * Math.abs(r.flow) / m, 14, "rgba(" + DN + ",.7)"); word(c, r.t, 8, y, 12, TX, "left", 700); });
    },
    crypto: function (c, w, h, d) {
      var b = d.big.slice(0, 10), r = b.map(function (x) { return Math.max(11, Math.sqrt(x.mc / b[0].mc) * h * 0.47); }), at = [[0.17, 0.5], [0.8, 0.3], [0.9, 0.78], [0.66, 0.84], [0.4, 0.16], [0.37, 0.86], [0.6, 0.12], [0.97, 0.52], [0.5, 0.93], [0.7, 0.57]];
      b.forEach(function (x, i) { var X = at[i][0] * w, Y = at[i][1] * h, R = i ? Math.max(15, r[i]) : Math.min(r[0], w * 0.2); c.fillStyle = mix(100 * x.d1, 6); c.beginPath(); c.arc(X, Y, R, 0, 6.3); c.fill(); word(c, x.s, X, Y, Math.max(9.5, Math.min(22, R * 0.52)), "#fff", "center", 700); });
    },
    yields: function (c, w, h, d) {
      var q = d.curve, Z = span(q.now.concat(q["1Y"], q["1M"])), n = q.k.length, X = function (i) { return 18 + (w - 36) * i / (n - 1); }, Y = function (v) { return h - 26 - (h - 42) * (v - Z[0]) / (Z[1] - Z[0]); };
      [["1Y", "rgba(160,168,184,.75)", 1.8], ["1M", "rgba(150,110,220,.75)", 1.8], ["now", "#c084fc", 3]].forEach(function (s) { c.strokeStyle = s[1]; c.lineWidth = s[2]; path(c, q[s[0]], X, Y); c.stroke(); }); c.lineWidth = 1;
      q.now.forEach(function (v, i) { c.fillStyle = "#e6d0ff"; c.beginPath(); c.arc(X(i), Y(v), 3.4, 0, 6.3); c.fill(); if (i % 2 === 0) word(c, q.k[i], X(i), h - 11, 11, TX2, "center"); });
    },
    repo: function (c, w, h, d) {
      var f = d.fan.slice(-130), n = f.length, lo = {}, hi = {}; d.low.forEach(function (x) { lo[x[0]] = x[1]; }); d.high.forEach(function (x) { hi[x[0]] = x[1]; });
      var A = f.map(function (x) { return lo[x[0]]; }), B = f.map(function (x) { return hi[x[0]]; }), Z = span([].concat(A, B, f.map(function (x) { return x[1]; }), f.map(function (x) { return x[5]; }))), X = function (i) { return w * i / (n - 1); }, Y = function (v) { return h - 8 - (h - 16) * (v - Z[0]) / (Z[1] - Z[0]); };
      c.fillStyle = "rgba(223,255,0,.2)"; c.beginPath(); f.forEach(function (x, i) { c[i ? "lineTo" : "moveTo"](X(i), Y(x[5])); }); for (var i = n - 1; i >= 0; i--) c.lineTo(X(i), Y(f[i][1])); c.fill();
      c.setLineDash([5, 4]); c.strokeStyle = "#8a91a0"; [A, B].forEach(function (v) { path(c, v, X, Y); c.stroke(); }); c.setLineDash([]);
      c.strokeStyle = "#dfff00"; c.lineWidth = 2.4; path(c, f.map(function (x) { return x[3]; }), X, Y); c.stroke(); c.lineWidth = 1;
    },
    cal: function (c, w, h, d) {
      var E = events(d.weeks), next = events(d.weeks, d.now)[0], from = next ? monday(iso(new Date(next.at))) : d.weeks[0].week, q = w / 5, top = 30, n = Math.floor((h - top - 4) / 22);
      for (var i = 0; i < 5; i++) {
        var s = plus(from, i), L = E.filter(function (e) { return iso(new Date(e.at)) === s; }), seen = {};
        if (i) { c.fillStyle = LINE; c.fillRect(i * q, 0, 1, h); }
        word(c, DAY[i + 1] + " " + (+s.slice(8)), i * q + q / 2, 15, 12.5, s === iso(new Date(d.now)) ? "#ffc446" : TX2, "center", 700);
        L.sort(function (a, b) { return b.big - a.big || a.at - b.at; }).filter(function (e) { if (seen[e.name]) return false; return (seen[e.name] = true); }).slice(0, n).sort(function (a, b) { return a.at - b.at; }).forEach(function (e, k) { var y = top + k * 22; bar(c, i * q + 4, y, q - 8, 18, e.big ? "rgba(255,110,80,.55)" : "rgba(255,196,70,.3)"); c.font = "600 10.500px " + F; word(c, fit(c, e.name, q - 18), i * q + 9, y + 9.5, 10.5, "#fff"); });
      }
    },
    news: function (c, w, h, d) {
      var R = rows(h, 8);
      (d.news || []).slice(0, R.n).forEach(function (r, i) { var y = R.y(i), t = String(r.ticker || "").split(",")[0]; bar(c, 10, y - 9, 46, 18, "rgba(255,145,77,.4)"); word(c, t, 33, y, 11.5, "#fff", "center", 700); c.font = "500 12.500px " + F; word(c, fit(c, r.title, w - 74), 64, y, 12.5, TX, "left", 500); });
    }
  };

  var api = { version: "1.0.1", cards: CARDS, say: SAY, draw: DRAW, events: events, when: when, lines: lines, squares: squares, strongest: strongest, monday: monday, pct: pct, cash: cash, day: day, own: OWN };
  root.JHLauncher = api;
  if (typeof module !== "undefined" && module.exports) module.exports = api;

  /* ------------------------------------------------------------------ the page */
  api.page = function (win) {
    var doc = win.document, grid = doc.getElementById("lz-grid"), T = win.JHToolCats, GOT = {}, el = doc.documentElement;
    CARDS.forEach(function (k) { var cat = k.cat && T && T.byId(k.cat); k.ink = k.rgb || (cat && cat.rgb) || "77,163,255"; k.svg = k.own ? '<svg viewBox="0 0 24 24" aria-hidden="true">' + OWN[k.own] + "</svg>" : cat ? T.svg(cat.icon) : ""; });
    grid.innerHTML = CARDS.map(function (k) { return '<a class="lz" id="lz-' + k.id + '" href="' + esc(k.href) + '" style="--c:' + k.ink + '"><canvas aria-hidden="true"></canvas><span class="lz-i">' + k.svg + '</span><b>' + esc(k.name) + '</b><small>&nbsp;</small><time>&nbsp;</time></a>'; }).join("");

    function read(name) { return win.fetch(DATA + name).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    /* this week's calendar; once its last big release is out, next week's as well */
    function week() { var now = Date.now(), m = monday(iso(new Date(now))); return read("econ-calendar/weeks/" + m + ".json").then(function (a) { if (events([a], now).length) return { weeks: [a], now: now }; return read("econ-calendar/weeks/" + plus(m, 7) + ".json").then(function (b) { return { weeks: [a, b], now: now }; }, function () { return { weeks: [a], now: now }; }); }); }
    function get(k) { var c = GOT[k.doc]; if (c && Date.now() - c.at < 6e4 * (k.every || 30)) return c.p; c = GOT[k.doc] = { at: Date.now(), p: k.doc === "week" ? week() : read(k.doc) }; c.p.catch(function () { delete GOT[k.doc]; }); return c.p; }

    function paint(k) {
      var a = doc.getElementById("lz-" + k.id), cv = a.querySelector("canvas"), w = a.clientWidth, h = a.clientHeight; if (!k.data || !w || !h) return;
      var r = Math.min(2, win.devicePixelRatio || 1), c = cv.getContext("2d"); cv.width = Math.round(w * r); cv.height = Math.round(h * r); c.setTransform(r, 0, 0, r, 0, 0); c.clearRect(0, 0, w, h);
      DRAW[k.id](c, w, h, k.data); k.w = w; k.h = h;
    }
    function show(k) {
      return get(k).then(function (d) {
        if (k.data === d) return; k.data = d; var a = doc.getElementById("lz-" + k.id), s = SAY[k.id](d); paint(k);
        a.querySelector("small").innerHTML = s[0].split(", ").map(function (x) { return x.length < 25 ? "<span>" + esc(x) + "</span>" : esc(x); }).join(", "); var t = a.querySelector("time"); t.textContent = day(s[1]); if (s[1]) { t.dateTime = s[1]; t.className = Date.now() - Date.parse(s[1] + "T21:00:00Z") > 5 * 864e5 ? "old" : ""; }
        a.setAttribute("aria-label", k.name + ". " + s[0] + (s[1] ? ", " + day(s[1]) : "")); a.classList.add("on"); k.bad = false;
      }).catch(function (e) { k.bad = true; if (!k.data) doc.getElementById("lz-" + k.id).querySelector("small").textContent = "No preview right now, the page opens"; if (win.console) win.console.warn("launcher", k.id, e && e.message); });
    }
    function count() { var on = CARDS.filter(function (k) { return k.data; }).length, bad = CARDS.filter(function (k) { return k.bad; }).length; el.setAttribute("data-lz-drawn", on); el.setAttribute("data-lz-bad", bad); el.setAttribute("data-lz-ready", CARDS.every(function (k) { return !k.seen || k.data || k.bad; }) ? "true" : "no"); }
    function look(k) { k.seen = true; return show(k).then(count); }
    /* only the cards on the screen are read and drawn */
    var io = win.IntersectionObserver ? new win.IntersectionObserver(function (es) { es.forEach(function (e) { var k = CARDS.filter(function (x) { return "lz-" + x.id === e.target.id; })[0]; k.near = e.isIntersecting; if (k.near) look(k); }); }, { rootMargin: "120px" }) : null;
    CARDS.forEach(function (k) { if (io) io.observe(doc.getElementById("lz-" + k.id)); else { k.near = true; look(k); } });
    function again() { if (!doc.hidden) CARDS.forEach(function (k) { if (k.near) look(k); }); }
    win.setInterval(again, 6e4); doc.addEventListener("visibilitychange", again);
    var rt; win.addEventListener("resize", function () { win.clearTimeout(rt); rt = win.setTimeout(function () { CARDS.forEach(function (k) { var a = doc.getElementById("lz-" + k.id); if (k.data && (a.clientWidth !== k.w || a.clientHeight !== k.h)) paint(k); }); }, 150); });
    /* arrow keys walk the cards; Enter opens one, as on any link */
    grid.addEventListener("keydown", function (e) {
      var L = [].slice.call(grid.children), i = L.indexOf(doc.activeElement), per = 1, step = { ArrowRight: 1, ArrowLeft: -1 }[e.key]; if (i < 0 || e.ctrlKey || e.metaKey || e.altKey) return;
      while (per < L.length && L[per].offsetTop === L[0].offsetTop) per++;
      if (e.key === "ArrowDown") step = per; if (e.key === "ArrowUp") step = -per; if (e.key === "Home") step = -i; if (e.key === "End") step = L.length - 1 - i;
      if (step == null) return; e.preventDefault(); var to = L[i + step]; if (to) to.focus();
    });
  };
})(typeof window !== "undefined" ? window : this);
