/* jh-chart-breadth.js 1.0.0 (2026-12-28) - S&P 500 market breadth panes for chart.html, back to 1998.
   Khalid, Dec 28 2026 14:18 UTC: "Keep adding popular charting features and charting tools from other high end platforms such
   as bloomberg to my platform (whatever it doesnt have) keep working on adding proven trend reversal detection tools and top
   tools and bottom tools to my system that it doesnt have".

   The breadth family StockCharts and Bloomberg chart beside an index, counted over the S&P 500 members OF EACH DAY (members
   that later left are counted while they were in, so no survivor bias) from Khalid's Sharadar history: daily counts in
   /data/sp500-breadth.json, kept by justhodl-sharadar-bank. A pane shows on any symbol's chart, by date: a day's breadth is
   used from the end of that day, so an intraday bar never sees the day's closing count.

     xbmco  McClellan oscillator (ratio-adjusted): 19-day minus 39-day average of (advancers - decliners) / (adv + dec) x 1000.
            Crossing back up through -80 is one of the two bottom tools that beat luck in both periods. TESTED EDGE.
     xbp200 Members above their 200-day average (%). Climbing back above 15% after a washout: TESTED EDGE (10 times only).
     xbp50  Members above their 50-day average (%). Washouts under 10%: no edge.
     xbnhl  New 52-week highs minus new lows, with the High-Low index (10-day average of highs / (highs + lows)).
     xbadl  Advance-decline line (running total of advancers minus decliners) and the McClellan summation index.
     xbtrin Arms index (TRIN), 10-day average: above 1.5 = heavy selling pressure. No edge.
     xbzbt  Zweig breadth thrust gauge: 10-day average share of advancers; from under 40% to over 61.5% in 10 days. No edge here.

   Tested on 1998-2010, then checked on 2011-2026 against random days of the same count (ops 19105, 41 tools in all).
   1.0.1: new highs minus new lows reads as a whole number; data() hands the worked series to the strategy ranking. */
(function () {
  "use strict";
  var VERSION = "1.0.1";
  var URL = "/data/sp500-breadth.json";
  var UP = "#26a69a", DN = "#ef5350", GUIDE = "rgba(150,150,150,.55)", AMBER = "#f0b429";
  function num(x) { return typeof x === "number" && isFinite(x); }
  function day(t) { return new Date(t * 1000).toISOString().slice(0, 10); }
  function ema(a, n) { var o = new Array(a.length).fill(NaN), al = 2 / (n + 1), v = NaN, i; for (i = 0; i < a.length; i++) { if (!num(a[i])) { o[i] = v; continue; } v = isNaN(v) ? a[i] : v + al * (a[i] - v); o[i] = v; } return o; }
  function sma(a, n) { var o = new Array(a.length).fill(NaN), s = 0, k = 0, i; for (i = 0; i < a.length; i++) { s += num(a[i]) ? a[i] : 0; k++; if (k > n) { s -= num(a[i - n]) ? a[i - n] : 0; k--; } if (k === n) o[i] = s / n; } return o; }

  var REC = {
    xbmco: { name: "McClellan oscillator", verdict: "edge", sig: "crossing back up through -80",
      early: "35 times 1998-2010: S&P 500 +2.0% a month later (any day +0.5%), +4.9% three months later (any day +1.6%)",
      late: "46 times 2011-2026: +2.1% a month later (any day +1.0%), +4.8% three months later (any day +3.0%)",
      luck: "random days did as well 3 to 4 times in 100 in each period", caveat: "Weaker at -60 and -100, so read -80 as a guide, not a law.",
      what: "Ratio-adjusted McClellan oscillator over the S&P 500 members of each day: the 19-day minus the 39-day average of (advancers - decliners) / (advancers + decliners) x 1000." },
    xbp200: { name: "Members above their 200-day average", verdict: "edge", sig: "climbing back above 15% after a washout",
      early: "5 times 1998-2010: S&P 500 +5.1% a month later (any day +0.5%)", late: "5 times 2011-2026: +4.7% a month later (any day +1.0%), +8.1% three months later (any day +3.0%)",
      luck: "random days did as well 2 times in 100 in each period", caveat: "Only 10 times since 1998, so the size of the edge is uncertain.",
      what: "Share of the S&P 500 members of each day closing above their own 200-day average." },
    xbp50: { name: "Members above their 50-day average", verdict: "none", sig: "climbing back above 10%",
      early: "12 times 1998-2010: -1.8% a month later (any day +0.5%)", late: "10 times 2011-2026: +0.9% a month later (any day +1.0%)", luck: "no better than random days", caveat: "",
      what: "Share of the S&P 500 members of each day closing above their own 50-day average." },
    xbnhl: { name: "New highs minus new lows", verdict: "none", sig: "new-low climax, Hindenburg Omen, new highs fading, Titanic syndrome",
      early: "none of the four beat random days in 1998-2010", late: "none in 2011-2026 either", luck: "", caveat: "",
      what: "Members at a new 52-week closing high minus members at a new low; the line is the High-Low index, the 10-day average of highs / (highs + lows) in %." },
    xbadl: { name: "Advance-decline line", verdict: "chart", sig: "",
      early: "", late: "", luck: "", caveat: "A chart of participation, not a signal: it was not tested as one.",
      what: "Running total of advancers minus decliners among the S&P 500 members of each day, with the McClellan summation index (running total of the oscillator)." },
    xbtrin: { name: "Arms index (TRIN), 10-day", verdict: "none", sig: "10-day average above 1.5",
      early: "13 times 1998-2010: +1.4% a month later (any day +0.5%), not beyond luck", late: "33 times 2011-2026: +1.1% (any day +1.0%)", luck: "no better than random days", caveat: "",
      what: "(advancers / decliners) / (up volume / down volume) over the S&P 500 members, averaged over 10 days. Above 1 means selling pressure outweighs the count." },
    xbzbt: { name: "Zweig breadth thrust gauge", verdict: "none", sig: "10-day share of advancers from under 40% to over 61.5% within 10 days",
      early: "10 times 1998-2010: +2.3% a month later (any day +0.5%), not beyond luck", late: "19 times 2011-2026: -0.8% a month later (any day +1.0%)", luck: "no better than random days on S&P 500 members", caveat: "Zweig used every NYSE issue; this counts S&P 500 members.",
      what: "10-day average of advancers / (advancers + decliners) among the S&P 500 members." }
  };
  var IDS = Object.keys(REC);
  function tipText(id) {
    var r = REC[id]; if (!r) return "";
    var v = r.verdict === "edge" ? "TESTED EDGE (bottoms): " + r.sig : r.verdict === "none" ? "Tested, no edge: " + r.sig : "Chart feature";
    return [r.name, r.what, v, r.early, r.late, r.luck, r.caveat, "S&P 500 members of each day since 1998, from your Sharadar history. Tested on 1998-2010, checked on 2011-2026 (41 top and bottom tools tested in all)."].filter(Boolean).join("\n");
  }

  /* ---------------------------------------------------------------- data */
  var DOC = null, P = null, CALC = null;
  function load() {
    if (DOC) return Promise.resolve(DOC);
    if (P) return P;
    P = fetch(URL, { cache: "no-store" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); })
      .then(function (d) { DOC = d; CALC = calc(d); return d; }, function (e) { P = null; throw e; });
    return P;
  }
  function calc(doc) {
    var cols = doc.cols || [], ix = {}; cols.forEach(function (c, i) { ix[c] = i; });
    var rows = (doc.rows || []).filter(function (r) { return r && r[ix.n]; });
    var n = rows.length, t = [], ra = [], adl = [], p200 = [], p50 = [], nhnl = [], hl = [], trin = [], adr = [], cum = 0, i;
    for (i = 0; i < n; i++) {
      var r = rows[i], a = r[ix.adv], d = r[ix.dec], tot = a + d;
      t.push(Date.parse(r[0] + "T00:00:00Z") / 1000);
      ra.push(tot > 0 ? (a - d) / tot * 1000 : NaN);
      cum += a - d; adl.push(cum);
      p200.push(r[ix.n200] >= 400 ? r[ix.a200] / r[ix.n200] * 100 : NaN);
      p50.push(r[ix.n50] >= 400 ? r[ix.a50] / r[ix.n50] * 100 : NaN);
      nhnl.push(r[ix.nh] - r[ix.nl]);
      hl.push(r[ix.nh] + r[ix.nl] > 0 ? r[ix.nh] / (r[ix.nh] + r[ix.nl]) * 100 : 50);
      var uv = r[ix.upv], dv = r[ix.dnv];
      trin.push(d > 0 && a > 0 && uv > 0 && dv > 0 ? (a / d) / (uv / dv) : NaN);
      adr.push(tot > 0 ? a / tot : NaN);
    }
    var e19 = ema(ra, 19), e39 = ema(ra, 39), mco = e19.map(function (x, k) { return x - e39[k]; });
    var msi = [], s = 0; mco.forEach(function (x) { s += num(x) ? x : 0; msi.push(s); });
    var out = { t: t, xbmco: { v: mco, s: null }, xbp200: { v: p200 }, xbp50: { v: p50 }, xbnhl: { v: nhnl, s: sma(hl, 10) }, xbadl: { v: adl, s: msi },
      xbtrin: { v: sma(trin, 10) }, xbzbt: { v: ema(adr, 10).map(function (x) { return x * 100; }) } };
    out.sig = { xbmco: spaced(mco, function (k) { return mco[k] > -80 && mco[k - 1] <= -80; }, 21),
      xbp200: spaced(p200, function (k) { return p200[k] > 15 && p200[k - 1] <= 15; }, 42),
      xbp50: spaced(p50, function (k) { return p50[k] > 10 && p50[k - 1] <= 10; }, 21),
      xbtrin: spaced(out.xbtrin.v, function (k) { return out.xbtrin.v[k] > 1.5 && out.xbtrin.v[k - 1] <= 1.5; }, 21),
      xbzbt: zweig(out.xbzbt.v) };
    out.first = rows.length ? rows[0][0] : null; out.last = rows.length ? rows[rows.length - 1][0] : null;
    return out;
  }
  function spaced(a, test, gap) { var o = [], last = -1e9, k; for (k = 1; k < a.length; k++) if (num(a[k]) && num(a[k - 1]) && test(k) && k - last >= gap) { o.push(k); last = k; } return o; }
  function zweig(z) { var o = [], last = -1e9, low = -1e9, k; for (k = 1; k < z.length; k++) { if (z[k] < 40) low = k; if (z[k] > 61.5 && z[k - 1] <= 61.5 && k - low <= 10 && k - last >= 63) { o.push(k); last = k; } } return o; }
  /* the breadth value each chart bar may see: the last day that ENDED before the next bar starts (no look-ahead intraday) */
  function mapBars(d, C) {
    var t = C.t, j = -1, idx = [], i;
    for (i = 0; i < d.length; i++) {
      var cut = i + 1 < d.length ? d[i + 1].time : d[i].time + (i > 0 ? Math.min(86400 * 40, d[i].time - d[i - 1].time) : 86400);
      while (j + 1 < t.length && t[j + 1] + 86400 <= cut) j++;
      idx.push(j);
    }
    return idx;
  }

  function readout(ctx, text, short, tip) {
    var ve = ctx.head && ctx.head.querySelector && ctx.head.querySelector(".osc-v");
    if (ve) { ve.textContent = (typeof window !== "undefined" && window.innerWidth < 640) ? short : text; ve.title = tip; }
    if (ctx.head && tip) ctx.head.title = tip;
  }
  function draw(ctx) {
    if (!ctx || !ctx.c || !ctx.o) return null;
    var id = ctx.o.id, R = REC[id]; if (!R) return null;
    ctx.out = ctx.out || [];
    if (!CALC) {
      readout(ctx, R.name + " loading…", "loading…", tipText(id));
      load().then(function () { if (window.jhIndicatorOn && window.jhIndicatorOn(id) && window.jhToggleIndicator) window.jhToggleIndicator(id, true); },
        function () { readout(ctx, R.name + ": breadth history could not be read", "not read", tipText(id)); });
      return null;
    }
    var d = (ctx.d || []).filter(function (b) { return b && typeof b.time === "number"; });
    if (!d.length) return null;
    var C = CALC, map = mapBars(d, C), L = C[id], c = ctx.c, main = [], sec = [], k;
    for (k = 0; k < d.length; k++) {
      var j = map[k]; if (j < 0) continue;
      if (num(L.v[j])) main.push({ time: d[k].time, value: L.v[j] });
      if (L.s && num(L.s[j])) sec.push({ time: d[k].time, value: L.s[j] });
    }
    if (!main.length) { readout(ctx, R.name + ": breadth starts " + C.first, "from " + C.first, tipText(id)); return null; }
    function guide(v, col) { var g = c.addLineSeries({ color: col || GUIDE, lineWidth: 1, lineStyle: 2, lastValueVisible: false, priceLineVisible: false, crosshairMarkerVisible: false, title: "" }); g.setData(main.map(function (p) { return { time: p.time, value: v }; })); ctx.out.push(g); }
    var host;
    if (id === "xbmco") { guide(0); guide(-80, "rgba(38,166,154,.85)"); guide(80, "rgba(239,83,80,.6)"); }
    else if (id === "xbp200") { guide(15, "rgba(38,166,154,.85)"); guide(50); guide(85, "rgba(239,83,80,.5)"); }
    else if (id === "xbp50") { guide(10, "rgba(38,166,154,.7)"); guide(50); guide(90, "rgba(239,83,80,.5)"); }
    else if (id === "xbtrin") { guide(1); guide(1.5, "rgba(38,166,154,.7)"); }
    else if (id === "xbzbt") { guide(40, "rgba(38,166,154,.7)"); guide(61.5, AMBER); }
    if (id === "xbnhl") {
      host = c.addHistogramSeries({ priceLineVisible: false, lastValueVisible: true, title: "Highs - lows" });
      host.setData(main.map(function (p) { return { time: p.time, value: p.value, color: p.value >= 0 ? "rgba(38,166,154,.75)" : "rgba(239,83,80,.75)" }; }));
      ctx.out.push(host);
      if (sec.length) { var hs = c.addLineSeries({ color: AMBER, lineWidth: 1, priceScaleId: "jhbhl", lastValueVisible: true, priceLineVisible: false, title: "High-Low index" }); hs.setData(sec); ctx.out.push(hs); try { c.priceScale("jhbhl").applyOptions({ visible: false }); } catch (e) {} }
    } else {
      if (id === "xbadl" && sec.length) { var ms = c.addLineSeries({ color: AMBER, lineWidth: 1, priceScaleId: "jhbsi", lastValueVisible: false, priceLineVisible: false, title: "Summation" }); ms.setData(sec); ctx.out.push(ms); try { c.priceScale("jhbsi").applyOptions({ visible: false }); } catch (e) {} }
      host = c.addLineSeries({ color: ctx.o.c || UP, lineWidth: 2, lastValueVisible: true, priceLineVisible: false, title: R.name, crosshairMarkerVisible: true, crosshairMarkerRadius: 3 });
      host.setData(main); ctx.out.push(host);
    }
    // signals on this chart's bars (first bar that sees the signal day)
    var sig = C.sig[id] || [], marks = [], seen = {};
    for (k = 0; k < d.length; k++) {
      var jj = map[k]; if (jj < 0) continue;
      sig.forEach(function (s) { if (!seen[s] && s <= jj && (k === 0 || map[k - 1] < s)) { seen[s] = 1; marks.push({ time: d[k].time, position: "belowBar", color: R.verdict === "edge" ? UP : "rgba(150,150,150,.9)", shape: "arrowUp", size: 1 }); } });
    }
    if (marks.length && host.setMarkers) { try { host.setMarkers(marks.slice(-200)); } catch (e) {} }
    var jl = map[map.length - 1], now = L.v[jl];
    var lastSig = sig.length ? day(C.t[sig[sig.length - 1]]) : null;
    var nowTxt = !num(now) ? "—" : id === "xbtrin" ? now.toFixed(2) : id === "xbnhl" ? String(Math.round(now)) : Math.abs(now) >= 1000 ? Math.round(now).toLocaleString("en-US") : now.toFixed(id === "xbmco" ? 0 : 1) + (id === "xbp200" || id === "xbp50" || id === "xbzbt" ? "%" : "");
    var tag = R.verdict === "edge" ? "tested edge" : R.verdict === "none" ? "no edge, reference" : "chart";
    var flag = "";
    if (id === "xbmco" && num(now) && now <= -80) flag = " · OVERSOLD";
    if (id === "xbp200" && num(now) && now <= 15) flag = " · WASHOUT";
    var text = R.name + " " + nowTxt + flag + (lastSig ? " · last signal " + lastSig : "") + " · " + tag + " · as of " + day(C.t[jl]);
    readout(ctx, text, R.name.split(" (")[0] + " " + nowTxt + flag, tipText(id));
    return main;
  }
  var api = { version: VERSION, ids: IDS, record: REC, tipText: tipText, calc: calc, mapBars: mapBars, draw: draw, load: load,
    data: function () { return CALC; }, _set: function (doc) { DOC = doc; CALC = calc(doc); }, math: { ema: ema, sma: sma } };
  if (typeof window !== "undefined") window.JHBreadth = api;
  if (typeof module !== "undefined" && module.exports) module.exports = api;
})();
