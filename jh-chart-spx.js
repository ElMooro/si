/* jh-chart-spx.js 1.0.0 (2026-12-30) - the "S&P 500" drop box on chart.html's top bar, and the windows it opens.
   Khalid, Dec 30 2026 15:23 UTC: "I like the sp500 earnings breadth and growth indictator on my chart add more sp 500 indicator to my
   chart under a drop box sp500 also add ccc semi worst indicator there and financial conditions indicator and us treasuries total fails
   to deliver and fails to receive and any n plumbing and risk indicator there".

   One button, right beside Indicators: six groups, each row with today's reading and its change from a year ago, one press switches its
   window on or off, the i says what it is, where it comes from, how far back it goes and what the S&P 500 did after its worst readings.
   Twenty-three windows are drawn here (engine entries sp..., k spxb); the rest of the list are windows the chart already had.
   Nothing is computed on a server for this file: it reads documents other JustHodl engines already write every day (earnings growth,
   plumbing gauges, New York Fed dealer fails, crisis score, alarm board, S&P 500 breadth) and the FRED series and S&P 500 prices the
   chart already reads. A reading stands from the day it is for (a month's from its last day), so a bar never sees a later one.
   RECORD: one question for all, "does the S&P 500 fall 10% or more within six months after a reading in the most stressed fifth of the
   indicator's own past?", asked on 1996-2010 and again on 2011 to Dec 29 2026 with scripts/khalid_ind/trial.py's rules (readings only
   from the day they were out). None held up in both periods.
   jh-reskin-skip: red means stressed here and the colors follow the page's own variables otherwise. */
(function () {
  "use strict";
  var VERSION = "1.0.0", PROXY = "https://justhodl-data-proxy.raafouis.workers.dev", DAY = 86400;
  var RED = "#ef5350", GREEN = "#26a69a", AMBER = "#f0b429", BLUE = "#42a5f5", CYAN = "#4fc3f7", GREY = "#868b99", GUIDE = "rgba(150,150,150,.5)";
  var W = typeof window !== "undefined" ? window : null, D = W ? W.document : null;
  /* [share of days followed by a 10% fall, the usual share, separate times, first year tested, right order of 100] */
  var RECORD = {"spbeat":{"v":"none","e":[50.0,34.9,2,1999,76],"l":[null,21.4,0,2011,44]},"sprev":{"v":"none","e":[33.8,34.9,3,1999,61],"l":[5.5,21.4,4,2011,33]},"spsec":{"v":"none","e":[42.6,34.9,3,1999,51],"l":[0.6,21.4,2,2011,35]},"spmar":{"v":"none","e":[59.0,30.8,1,1996,81],"l":[null,21.4,0,2011,56]},"sperp":{"v":"none","e":[30.8,30.8,3,1996,57],"l":[null,21.4,0,2011,49]},"sppe":{"v":"none","e":[33.5,30.8,4,1996,58],"l":[17.1,21.4,2,2011,49]},"spdd":{"v":"none","e":[35.3,30.8,3,1996,58],"l":[0.9,21.4,3,2011,53]},"sp200":{"v":"none","e":[70.0,30.8,7,1996,77],"l":[21.0,21.4,8,2011,58]},"speqw":{"v":"none","e":[77.4,40.7,1,2006,81],"l":[16.1,21.4,2,2011,52]},"spccc":{"v":"none","e":[69.0,37.6,3,2000,82],"l":[0.0,21.4,2,2011,43]},"sphy":{"v":"none","e":[63.8,37.6,3,2000,83],"l":[null,21.4,1,2011,49]},"spfci":{"v":"none","e":[66.5,30.8,1,1996,76],"l":[null,21.4,0,2011,49]},"spfsi":{"v":"none","e":[51.1,33.1,5,1997,78],"l":[5.3,21.4,8,2011,52]},"spfail":{"v":"none","e":[30.5,30.8,8,1996,53],"l":[18.9,21.4,7,2011,48]},"spplm":{"v":"none","e":[75.4,37.6,4,2000,72],"l":[22.7,21.4,6,2011,56]},"sprepo":{"v":"none","e":[40.2,34.2,7,2001,47],"l":[21.7,21.4,12,2011,53]},"spbill":{"v":"none","e":[35.0,28.7,1,2004,61],"l":[27.1,21.4,9,2011,51]},"spcurve":{"v":"none","e":[32.5,34.7,7,1999,56],"l":[20.6,21.4,5,2011,46]},"spres":{"v":"short","e":null,"l":[100.0,21.1,1,2013,64]},"spvix":{"v":"none","e":[33.7,30.8,5,1996,64],"l":[17.8,21.4,16,2011,53]},"spcri":{"v":"none","e":[65.1,30.9,2,2005,86],"l":[24.1,21.4,8,2011,58]},"spstress":{"v":"none","e":[56.9,34.7,6,1999,80],"l":[21.4,21.4,9,2011,55]},"spliqs":{"v":"none","e":[56.0,38.7,5,2000,70],"l":[25.2,21.4,7,2011,48]},"xeps":{"v":"none","e":[45.8,34.9,3,1999,63],"l":[4.1,21.4,4,2011,24]}};

  function num(x) { return typeof x === "number" && isFinite(x); }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function sec(d) { return Date.parse(d + "T00:00:00Z") / 1000; }
  function say(t) { return new Date(t * 1000).toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" }); }
  function today() { return Math.floor(Date.now() / 1000 / DAY) * DAY; }
  function monthEnd(m) { return Math.min(Date.UTC(+m.slice(0, 4), +m.slice(5, 7), 0) / 1000, today()); }

  /* ---------------------------------------------------------------- where the readings come from: each document once per visit */
  var SRC = {
    eg: { url: "/data/earnings-growth/history.json" }, pg: { url: "/data/plumbing-gauges.json" }, df: { url: "/data/fails-to-deliver/dealers.json" },
    cs: { url: "/data/crisis-scorecard-history.json" }, ab: { url: "/data/alarm-board-history.json" }, br: { url: "/data/sp500-breadth.json" },
    NFCI: { fred: 1 }, ANFCI: { fred: 1 }, STLFSI4: { fred: 1 }, VIXCLS: { fred: 1 }, "^GSPC": { px: 1, long: 1 }, RSP: { px: 1 }, SPY: { px: 1 }
  };
  var DOC = {}, WAIT = {}, FAIL = {};
  function closes(b) { var o = []; (b || []).forEach(function (x) { if (x && num(x.close) && x.close > 0) { var t = typeof x.time === "number" ? x.time : sec(String(x.time).slice(0, 10)); o.push([Math.floor(t / DAY) * DAY, x.close]); } }); return o; }
  function bars(k) { return W.jhKlines ? Promise.resolve(W.jhKlines(k, "1d")).then(function (b) { var o = closes(b); if (o.length < 250) throw new Error("few bars"); return o; }) : Promise.reject(new Error("the chart is not up yet")); }
  function read(k) {
    var s = SRC[k];
    if (s.long) return Promise.all([bars(k), fetch(PROXY + "/yf-ohlc?symbol=" + encodeURIComponent(k) + "&range=max&interval=1d").then(function (r) { return r.ok ? r.json() : {}; }).then(function (d) { return closes(d.bars); }).catch(function () { return []; })])
      .then(function (x) { var from = x[0][0][0]; return x[1].filter(function (p) { return p[0] < from; }).concat(x[0]); });      // the chart keeps bars from 1970; the S&P 500 goes back to 1927
    if (s.px) return bars(k);
    return fetch(s.fred ? PROXY + "/series?id=" + encodeURIComponent("fred:" + k) : s.url).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); })
      .then(function (d) { return s.fred ? (d.obs || []).filter(function (x) { return x && num(+x[1]) && x[1] !== null; }).map(function (x) { return [sec(String(x[0]).slice(0, 10)), +x[1]]; }) : d; });
  }
  function load(k) {
    if (DOC[k]) return Promise.resolve(DOC[k]);
    if (!WAIT[k]) WAIT[k] = read(k).then(function (d) { delete WAIT[k]; delete FAIL[k]; DOC[k] = d; return d; }, function (e) { delete WAIT[k]; FAIL[k] = Date.now(); throw e; });
    return WAIT[k];
  }

  /* ---------------------------------------------------------------- readings: {t:[day], v:[main], w:[second line]} */
  function pairs(a) { var o = { t: [], v: [] }; a.forEach(function (x) { if (num(x[1])) { o.t.push(x[0]); o.v.push(x[1]); } }); return o; }
  function monthly(f, how) { return function (d) { var x = (d.eg.fields || {})[f] || []; return pairs((d.eg.months || []).map(function (m, i) { return [monthEnd(m), num(x[i]) ? (how ? how(x[i]) : x[i]) : NaN]; })); }; }
  function gauge(id) { return function (d) { var g = (d.pg.gauges || []).filter(function (x) { return x.id === id; })[0]; if (!g) return pairs([]); var o = pairs(g.dates.map(function (x, i) { return [sec(x), g.values[i]]; })); o.level = g.now && g.now.level; return o; }; }
  function second(o, a) { var m = {}; a.forEach(function (x) { m[x[0]] = x[1]; }); o.w = o.t.map(function (t) { return num(m[t]) ? m[t] : NaN; }); return o; }
  function sectors(d) {
    var S = d.eg.sectors || {}, k = Object.keys(S);
    return pairs((d.eg.months || []).map(function (m, i) { var n = 0, up = 0; k.forEach(function (s) { if (num(S[s][i])) { n++; if (S[s][i] > 0) up++; } }); return [monthEnd(m), n >= 8 ? up : NaN]; }));
  }
  function fromHigh(d) { var h = 0; return pairs(d["^GSPC"].map(function (x) { h = Math.max(h, x[1]); return [x[0], (x[1] / h - 1) * 100]; })); }
  function from200(d) { var s = 0, q = d["^GSPC"]; return pairs(q.map(function (x, i) { s += x[1]; if (i >= 200) s -= q[i - 200][1]; return [x[0], i >= 199 ? (x[1] / (s / 200) - 1) * 100 : NaN]; })); }
  function equalWeight(d) { var m = {}, first = null; d.SPY.forEach(function (x) { m[x[0]] = x[1]; }); return pairs(d.RSP.map(function (x) { if (!m[x[0]]) return [x[0], NaN]; var r = x[1] / m[x[0]]; if (first === null) first = r; return [x[0], r / first * 100]; })); }
  function fails(d) {
    var c = d.df.cols || {}, a = c["treasury.deliver"] || [], b = c["treasury.receive"] || [], o = { t: [], v: [], w: [] };
    (d.df.weeks || []).forEach(function (w, i) { if (num(a[i]) && num(b[i])) { o.t.push(sec(w)); o.v.push(a[i] / 1000); o.w.push(b[i] / 1000); } });
    o.judge = o.v.map(function (x, i) { return x + o.w[i]; });
    return o;
  }
  function gaugesOn(d) { var c = d.pg.combined || {}; return pairs((c.months || []).map(function (m, i) { var n = c.have[i]; return [monthEnd(m), n >= 5 ? (c.elevated[i] + c.high[i] + c.extreme[i]) / n * 100 : NaN]; })); }
  function weekly(k, get) { return function (d) { var x = get(d[k]) || []; return pairs((d[k].weeks || []).map(function (w, i) { return [sec(w), x[i]]; })); }; }

  /* bad: +1 a high reading is the stressed side, -1 a low one. guide: lines worth seeing. */
  var EGS = "JustHodl's earnings growth engine, every member as the index stood that month", ICE = "ICE BofA index from FRED, kept by JustHodl since 1996", PLUMB = "JustHodl's plumbing gauges engine";
  var DEF = {
    spbeat: { n: "Companies beating forecasts", need: ["eg"], get: monthly("beat"), u: "%", d: 1, bad: -1, c: GREEN, every: "monthly", src: EGS, what: "Share of S&P 500 companies whose quarterly report in the last three months beat what analysts expected." },
    sprev: { n: "Sales breadth: growing minus falling", need: ["eg"], get: monthly("rev_net"), u: " pts", d: 0, bad: -1, c: GREEN, hist: 1, guide: [0], every: "monthly", src: EGS, what: "Share of S&P 500 companies whose sales are growing minus the share whose sales are falling, over their last four quarters." },
    spsec: { n: "Sectors with growing earnings", need: ["eg"], get: sectors, u: " of 11", d: 0, bad: -1, c: GREEN, hist: 1, every: "monthly", src: EGS, what: "How many S&P 500 sectors have more companies with growing earnings than with falling ones. Real estate counts from 2003." },
    spmar: { n: "Company profit margin", need: ["eg"], get: monthly("margin"), u: "%", d: 1, bad: -1, c: AMBER, every: "quarterly", src: "US Commerce Department (BEA) through JustHodl's earnings growth engine", what: "All US companies' profits after tax as a share of the economy (GDP). It covers the whole country, not only the S&P 500." },
    sperp: { n: "Earnings yield minus the 10-year", need: ["eg"], get: monthly("erp"), u: " pts", d: 1, bad: -1, c: CYAN, guide: [0], every: "monthly", src: "Shiller's earnings file and the Treasury's 10-year yield, through JustHodl's earnings growth engine", what: "What the S&P 500 earns on its price minus what a 10-year Treasury pays. Below zero, the Treasury pays more than stocks earn." },
    sppe: { n: "Price to earnings (P/E)", need: ["eg"], get: monthly("ey", function (x) { return x > 0 ? 100 / x : NaN; }), u: "x", d: 1, bad: 1, c: AMBER, every: "monthly", src: "Shiller's earnings file, through JustHodl's earnings growth engine", what: "The S&P 500's price over its last twelve months of reported earnings. It jumps in recessions, when earnings collapse (2009)." },
    spdd: { n: "Fall from its record high", need: ["^GSPC"], get: fromHigh, u: "%", d: 1, bad: -1, c: BLUE, area: 1, guide: [-10, -20], every: "daily", src: "S&P 500 daily closes, the chart's own", what: "How far the S&P 500 stands under its highest close so far. 10% is called a correction, 20% a bear market." },
    sp200: { n: "Distance from its 200-day average", need: ["^GSPC"], get: from200, u: "%", d: 1, bad: -1, c: BLUE, guide: [0], every: "daily", src: "S&P 500 daily closes, the chart's own", what: "How far the S&P 500 is above or below its average close of the last 200 trading days." },
    speqw: { n: "Average stock against the index", calm: 1, need: ["RSP", "SPY"], get: equalWeight, u: "", d: 1, bad: -1, c: GREEN, every: "daily", src: "Closes of the RSP and SPY funds, the chart's own", what: "The equal-weight S&P 500 (every company the same size) over the normal one, May 2003 = 100. Falling means a few giants carry the index." },
    spccc: { n: "CCC bonds: yield to worst", need: ["pg"], get: gauge("ccc_ytw"), u: "%", d: 2, bad: 1, c: AMBER, every: "daily", src: "ICE BofA CCC & Lower US High Yield Index, semi-annual yield to worst (FRED BAMLH0A3HYCSYTW), kept by JustHodl since 1996", what: "What the weakest US companies' bonds pay if they are repaid on the worst date for the holder. It rises first when lenders fear defaults." },
    sphy: { n: "High yield bonds: yield to worst", need: ["pg"], get: gauge("hy_ytw"), u: "%", d: 2, bad: 1, c: AMBER, every: "daily", src: ICE + " (BAMLH0A0HYM2SYTW)", what: "The same measure for all US high yield (junk) bonds." },
    spfci: { n: "Financial conditions (Chicago Fed)", need: ["NFCI", "ANFCI"], get: function (d) { return second(pairs(d.NFCI), d.ANFCI); }, u: "", d: 2, bad: 1, c: CYAN, c2: "rgba(240,180,41,.75)", two: ["Conditions", "Adjusted"], guide: [0], every: "weekly", src: "Chicago Fed's National Financial Conditions Index, from FRED (NFCI, ANFCI)", what: "105 measures of money, debt and stock markets and banks in one number. Above 0 is tighter than the average since 1971, below 0 is looser. The Chicago Fed revises its past a little every week. The thin line takes out what the economy alone explains." },
    spfsi: { n: "Financial stress (St. Louis Fed)", need: ["STLFSI4"], get: function (d) { return pairs(d.STLFSI4); }, u: "", d: 2, bad: 1, c: CYAN, guide: [0], every: "weekly", src: "St. Louis Fed Financial Stress Index, from FRED (STLFSI4)", what: "18 interest rates, spreads and volatility measures in one number. Above 0 is more stress than usual." },
    spfail: { n: "Treasury fails to deliver and to receive", need: ["df"], get: fails, u: "", pre: "$", post: "bn", d: 0, bad: 1, c: RED, c2: BLUE, two: ["To deliver", "To receive"], every: "weekly, out eight days later", src: "New York Fed primary dealer statistics, through JustHodl's fails to deliver engine", what: "US Treasuries the big dealers failed to hand over, and failed to get, all maturities and TIPS together. A week's figure adds up each day's open fails. High means bonds are scarce or the plumbing is jammed." },
    spplm: { n: "Plumbing gauges above normal", need: ["pg"], get: gaugesOn, u: "%", d: 0, bad: 1, c: AMBER, hist: 1, every: "monthly", src: PLUMB + ", 23 gauges (fewer in the early years)", what: "Of all the funding, Treasury, credit and dealer gauges with a record in that month, the share that stood above its own normal." },
    sprepo: { n: "Repo rate over the Fed's target", need: ["pg"], get: gauge("repo_spike"), u: " bp", d: 1, bad: 1, c: CYAN, guide: [15], every: "daily", src: "New York Fed and the Fed's target, through " + PLUMB, what: "What it costs to borrow cash overnight against Treasuries, over the Fed's target. A spike means cash is short (Sep 17 2019: 312 bp)." },
    spbill: { n: "4-week bill against the Fed's target", need: ["pg"], get: gauge("bill4w"), u: " bp", d: 1, bad: -1, c: CYAN, guide: [0], every: "daily", src: "US Treasury and the Fed's target, through " + PLUMB, what: "The 4-week Treasury bill's yield minus the Fed's target. Far below zero means a rush into the safest thing there is (Aug 2007, 2008)." },
    spcurve: { n: "Treasury market dislocation", need: ["pg"], get: gauge("curve_fit"), u: " bp", d: 1, bad: 1, c: AMBER, every: "daily", src: "US Treasury yields, through " + PLUMB, what: "How far Treasury yields stand from one smooth curve. It widens when dealers and funds can no longer iron out odd prices." },
    spres: { n: "Bank reserve scarcity (New York Fed)", need: ["pg"], get: gauge("rde"), u: "", d: 2, bad: -1, c: AMBER, guide: [0], every: "weekly", src: "New York Fed reserve demand elasticity, through " + PLUMB, what: "How much money market rates move when banks' reserves change. Near 0 reserves are plenty; the further below, the scarcer they are. The New York Fed has no figure before 2010." },
    spliqs: { n: "Liquidity strain score", need: ["ab"], get: weekly("ab", function (d) { return ((d.blocks || {}).liquidity || {}).score; }), u: " of 100", d: 0, bad: 1, c: AMBER, guide: [85], every: "weekly", src: "JustHodl's alarm board", what: "The two most strained parts of the money picture (Fed balance sheet, its bond holdings, lending, fails) against their own record, 0 to 100." },
    spvix: { n: "VIX", need: ["VIXCLS"], get: function (d) { return pairs(d.VIXCLS); }, u: "", d: 1, bad: 1, c: AMBER, guide: [20, 30], every: "daily", src: "Cboe, from FRED (VIXCLS)", what: "The swing in the S&P 500 that options price in for the next 30 days." },
    spstress: { n: "Market stress score", need: ["ab"], get: weekly("ab", function (d) { return ((d.blocks || {}).stress || {}).score; }), u: " of 100", d: 0, bad: 1, c: AMBER, guide: [85], every: "weekly", src: "JustHodl's alarm board", what: "The two most stressed parts of credit, European stress, Italy against Germany and fails, against their own record, 0 to 100." },
    spcri: { n: "Crisis score", need: ["cs"], get: weekly("cs", function (d) { return d.crisis_score; }), u: " of 100", d: 0, bad: 1, c: RED, guide: [80], every: "weekly", src: "JustHodl's crisis scorecard", what: "Your crisis engines in one number, 0 to 100, replayed week by week as each would have read at the time." }
  };
  /* the windows the chart already had; the ones with a reading here only show it in the list */
  var HAD = {
    xeps: { n: "Earnings breadth and growth", need: ["eg"], get: monthly("net"), u: " pts", d: 0, bad: -1, rec: 1, every: "monthly", src: EGS, what: "Share of S&P 500 companies with growing earnings minus the share with falling ones, with the index's own earnings growth as a line." },
    xval: { n: "CAPE valuation" },
    xbp200: { n: "Members above their 200-day average", need: ["br"], get: count("a200", "n200"), u: "%", d: 0, bad: -1 }, xbnhl: { n: "New highs minus new lows", need: ["br"], get: spread("nh", "nl"), u: "", d: 0, bad: -1 },
    xbadl: { n: "Advance-decline line" }, xbmco: { n: "McClellan oscillator" }, xcred: { n: "CCC credit spread trend" }, xliq: { n: "Fed net liquidity" }, xvts: { n: "VIX against 3-month VIX" }, xskew: { n: "SKEW: priced crash risk" },
    xfrag: { n: "Fragility: absorption, turbulence" }, xrai: { n: "Risk appetite" }, xrgm: { n: "Market regime, every engine" }
  };
  var GROUPS = [
    ["S&P 500 earnings and value", ["xeps", "spbeat", "sprev", "spsec", "spmar", "sperp", "sppe", "xval"]],
    ["S&P 500 price and breadth", ["spdd", "sp200", "speqw", "xbp200", "xbnhl", "xbadl", "xbmco"]],
    ["Credit and financial conditions", ["spccc", "sphy", "spfci", "spfsi", "xcred"]],
    ["US Treasury fails", ["spfail"]],
    ["Plumbing", ["spplm", "sprepo", "spbill", "spcurve", "spres", "spliqs", "xliq"]],
    ["Risk", ["spcri", "spstress", "spvix", "xvts", "xskew", "xfrag", "xrai", "xrgm"]]
  ];
  function count(a, b) { return function (d) { var c = d.br.cols, i = c.indexOf(a), j = c.indexOf(b); return pairs(d.br.rows.map(function (r) { return [sec(r[0]), r[j] >= 400 ? r[i] / r[j] * 100 : NaN]; })); }; }
  function spread(a, b) { return function (d) { var c = d.br.cols, i = c.indexOf(a), j = c.indexOf(b); return pairs(d.br.rows.map(function (r) { return [sec(r[0]), r[i] - r[j]]; })); }; }
  function def(id) { return DEF[id] || HAD[id] || null; }

  /* ---------------------------------------------------------------- the math */
  function at(t, x) { var lo = 0, hi = t.length - 1, k = -1; while (lo <= hi) { var m = (lo + hi) >> 1; if (t[m] <= x) { k = m; lo = m + 1; } else hi = m - 1; } return k; }
  function yearBack(t) { var d = new Date(t * 1000), y = d.getUTCFullYear() - 1, m = d.getUTCMonth(); return Date.UTC(y, m, Math.min(d.getUTCDate(), new Date(Date.UTC(y, m + 1, 0)).getUTCDate())) / 1000; }
  /* each reading's place among all readings up to it, 0 to 100, 100 = the most stressed so far; none in its first three years */
  function places(o, bad) {
    var v = o.judge || o.v, n = v.length, s = new Float64Array(n), out = new Array(n), i;
    for (i = 0; i < n; i++) {
      var x = v[i] * bad, lo = 0, hi = i; while (lo < hi) { var m = (lo + hi) >> 1; if (s[m] < x) lo = m + 1; else hi = m; }
      s.copyWithin(lo + 1, lo, i); s[lo] = x;
      var up = lo + 1; hi = i + 1; while (up < hi) { var q = (up + hi) >> 1; if (s[q] <= x) up = q + 1; else hi = q; }
      out[i] = o.t[i] - o.t[0] >= 3 * 365 * DAY ? (lo + up) / 2 / (i + 1) * 100 : NaN;
    }
    return out;
  }
  var DATA = {};
  function data(id) {
    if (DATA[id]) return DATA[id];
    var f = def(id); if (!f || !f.need) return null;
    var got = {}; if (!f.need.every(function (k) { got[k] = DOC[k]; return !!DOC[k]; })) return null;
    var o = f.get(got); if (!o.t.length) return null;
    o.p = places(o, f.bad); var L = o.t.length - 1, y = at(o.t, yearBack(o.t[L]));
    o.last = o.t[L]; o.first = o.t[0]; o.now = o.v[L]; o.now2 = o.w ? o.w[L] : NaN; o.place = o.p[L];
    if (y >= 0 && o.t[y] >= yearBack(o.last) - 45 * DAY) { o.ago = o.v[y]; o.ago2 = o.w ? o.w[y] : NaN; }
    return DATA[id] = o;
  }
  function need(id) { return Promise.all((def(id).need || []).map(load)).then(function () { return data(id); }); }
  function fmt(f, v, sign) {
    if (!num(v)) return "–";
    var s = Math.abs(v).toLocaleString("en-US", { minimumFractionDigits: f.d, maximumFractionDigits: f.d }), z = Number(Math.abs(v).toFixed(f.d)) === 0;
    return (z ? "" : v < 0 ? "−" : sign ? "+" : "") + (f.pre || "") + s + (f.post || "") + (sign ? (f.u === "%" ? " pts" : f.u === " of 100" || f.u === " of 11" ? "" : f.u) : f.u);
  }
  function hot(o, f) { return !!o && !f.calm && num(o.place) && o.place >= 80; }      // calm: a slow drift, so its place in history is no stress
  function where(o, f) {
    if (!num(o.place)) return "";
    var y = new Date(o.first * 1000).getUTCFullYear(), side = o.place >= 50, p = Math.min(99, Math.round(side ? o.place : 100 - o.place));
    return (side === f.bad > 0 ? "higher than " : "lower than ") + p + "% of its readings since " + y;
  }
  function reads(id) {
    var f = def(id), o = data(id); if (!o) return "";
    if (o.w && f.two && id === "spfail") return "to deliver " + fmt(f, o.now) + ", to receive " + fmt(f, o.now2);
    return fmt(f, o.now);
  }
  var SAY = { none: "no warning edge", short: "too short to judge" };
  function record(id) {
    var r = RECORD[id]; if (!r) return "";
    var one = function (z, name) { return !z ? "" : name + ": " + (num(z[0]) ? z[0].toFixed(0) + "% of the time, usual " + z[1].toFixed(0) + "%" : "it never stood there long enough to count") + ". "; };
    return "After its most stressed fifth of readings the S&P 500 fell 10% or more within six months. " + one(r.e, (r.e ? r.e[3] : "") + " to 2010") + one(r.l, (r.l ? r.l[3] : "") + " on") +
      (r.v === "short" ? "One stretch only, too short to judge." : "It did not hold up in both periods, so it shows stress but does not call falls on its own.");
  }
  function tip(id) {
    var f = def(id), o = data(id), a = [f.n, f.what];
    if (o) a.push("Now " + reads(id) + (num(o.ago) ? ", a year ago " + fmt(f, o.ago) : "") + (where(o, f) ? ", " + where(o, f) : "") + ". " + say(o.last) + ".");
    if (RECORD[id]) a.push(record(id));
    if (f.src) a.push("Source: " + f.src + ". Updated " + f.every + (o ? ", from " + say(o.first) : "") + ".");
    return a.join("\n");
  }

  /* ---------------------------------------------------------------- the window under the chart */
  function mapBars(d, t) {                         // the last reading whose day had ended before the next bar starts
    var j = -1, out = [], i;
    for (i = 0; i < d.length; i++) {
      var cut = i + 1 < d.length ? d[i + 1].time : d[i].time + (i > 0 ? Math.min(DAY * 40, d[i].time - d[i - 1].time) : DAY);
      while (j + 1 < t.length && t[j + 1] + DAY <= cut) j++;
      out.push(j);
    }
    return out;
  }
  function head(ctx, id, text, small) {
    var h = ctx.head, ve = h && h.querySelector && h.querySelector(".osc-v"); if (!ve) return;
    ve.textContent = W && W.innerWidth < 640 ? small : text; ve.title = tip(id); h.title = tip(id);
    if (D && !h.querySelector(".jhsp-i")) {
      css();
      var b = D.createElement("button"); b.type = "button"; b.className = "jhsp-i"; b.textContent = "i"; b.setAttribute("aria-label", "What is " + def(id).n);
      b.onclick = function (e) { e.stopPropagation(); card(id); };
      ve.parentNode.insertBefore(b, ve.nextSibling);
    }
  }
  function again(id) { if (W && W.jhIndicatorOn && W.jhIndicatorOn(id) && W.jhToggleIndicator) W.jhToggleIndicator(id, true); }
  function draw(ctx) {
    var id = ctx.o.id, f = DEF[id]; if (!f) return null;
    ctx.out = ctx.out || [];
    var o = data(id);
    if (!o) {
      var bad = f.need.some(function (k) { return FAIL[k] && Date.now() - FAIL[k] < 60000; });
      head(ctx, id, bad ? "its history could not be read, press it again in a minute" : "loading…", bad ? "not read" : "loading…");
      if (!bad) need(id).then(function () { again(id); }, function () { again(id); });
      return null;
    }
    var d = (ctx.d || []).filter(function (b) { return b && num(b.time); }); if (!d.length) return null;
    var c = ctx.c, m = mapBars(d, o.t), main = [], two = [], k;
    for (k = 0; k < d.length; k++) {
      var j = m[k]; if (j < 0) continue;
      main.push({ time: d[k].time, value: o.v[j], color: !f.two && !f.calm && num(o.p[j]) && o.p[j] >= 80 ? RED : f.c });
      if (o.w && num(o.w[j])) two.push({ time: d[k].time, value: o.w[j] });
    }
    if (!main.length) { head(ctx, id, "starts " + say(o.first), "from " + say(o.first)); return null; }
    (f.guide || []).forEach(function (g) {
      var s = c.addLineSeries({ color: GUIDE, lineWidth: 1, lineStyle: 2, lastValueVisible: false, priceLineVisible: false, crosshairMarkerVisible: false, title: "" });
      s.setData(main.map(function (p) { return { time: p.time, value: g }; })); ctx.out.push(s);
    });
    var fm = { type: "price", precision: f.d, minMove: Math.pow(10, -f.d) };
    if (two.length) { var s2 = c.addLineSeries({ color: f.c2, lineWidth: id === "spfail" ? 2 : 1, lastValueVisible: true, priceLineVisible: false, title: f.two[1], priceFormat: fm }); s2.setData(two); ctx.out.push(s2); }
    var opt = { color: f.c, lineWidth: 2, lastValueVisible: true, priceLineVisible: false, title: f.two ? f.two[0] : "", priceFormat: fm };
    var L = f.hist ? c.addHistogramSeries(Object.assign({ base: 0 }, opt)) : c.addLineSeries(Object.assign({ crosshairMarkerVisible: true, crosshairMarkerRadius: 3 }, opt));
    L.setData(f.two ? main.map(function (p) { return { time: p.time, value: p.value }; }) : main); ctx.out.push(L);
    var ch = num(o.ago) ? o.now - o.ago : NaN, r = RECORD[id];
    if (id === "spfail") ch += o.now2 - o.ago2;
    head(ctx, id, reads(id) + (num(ch) ? ", a year ago " + fmt(f, o.ago) + (id === "spfail" ? " and " + fmt(f, o.ago2) : "") : "") + (where(o, f) ? " · " + where(o, f).replace(" its readings", "").replace("% of since", "% since") : "") + (r ? " · " + SAY[r.v] : "") + " · " + say(o.last),
      (id === "spfail" ? fmt(f, o.now) + " / " + fmt(f, o.now2) : fmt(f, o.now)) + (num(ch) ? " · " + fmt(f, ch, true) + " y/y" : ""));
    return main;
  }

  /* ---------------------------------------------------------------- the drop box */
  var menu = null, btn = null;
  function css() {
    if (!D || D.getElementById("jhsp-css")) return;
    var s = D.createElement("style"); s.id = "jhsp-css";
    s.textContent = "#tfbar #btn-spx{color:var(--fg,#d1d4dc);border-color:" + CYAN + "}" +
      ".jhsp-i{margin-left:6px;width:18px;height:18px;border-radius:50%;border:1px solid " + AMBER + ";background:none;color:" + AMBER + ";font:italic 12px Georgia,serif;line-height:1;cursor:pointer;padding:0;pointer-events:auto;vertical-align:middle;flex:none}" +
      "#jhsp-menu{position:fixed;z-index:100000;display:none;box-sizing:border-box;width:min(440px,calc(100vw - 16px));max-height:76vh;overflow:auto;background:var(--bg2,#1e222d);border:1px solid var(--line,#2a2e39);border-radius:6px;box-shadow:0 8px 24px rgba(0,0,0,.4);padding:4px 0 6px;font:13px -apple-system,Segoe UI,Roboto,sans-serif;color:var(--fg,#d1d4dc)}" +
      "#jhsp-menu.on{display:block}#jhsp-menu .lab{display:flex;justify-content:space-between;padding:9px 44px 3px 12px;color:" + GREY + ";font-size:11px;letter-spacing:.04em;text-transform:uppercase}#jhsp-menu .lab span:last-child{text-transform:none;letter-spacing:0}" +
      "#jhsp-menu .row{display:flex;align-items:center}#jhsp-menu .row button.go{flex:1;min-width:0;display:grid;grid-template-columns:minmax(0,1fr) auto 74px;gap:8px;align-items:center;text-align:left;background:none;border:0;color:inherit;padding:6px 0 6px 12px;cursor:pointer;font:inherit;line-height:1.25}" +
      "#jhsp-menu .row button.go:hover{background:var(--hover,#2a2e39)}#jhsp-menu .row button.go.on .nm{color:" + CYAN + "}#jhsp-menu .v,#jhsp-menu .y{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}#jhsp-menu .y,#jhsp-menu .op{color:" + GREY + ";font-size:12px}#jhsp-menu .v.hot{color:" + RED + ";font-weight:600}" +
      "#jhsp-menu .nfo{background:none;border:0;color:" + AMBER + ";cursor:pointer;width:36px;padding:6px 0;font:italic 14px Georgia,serif}#jhsp-menu .foot{padding:8px 12px 4px;color:" + GREY + ";font-size:11.5px;line-height:1.45;border-top:1px solid var(--line,#2a2e39);margin-top:6px}" +
      "#jhsp-menu .off{background:none;border:1px solid var(--line,#2a2e39);border-radius:4px;color:inherit;font:inherit;font-size:12px;padding:4px 10px;cursor:pointer;margin:6px 0 2px 12px}" +
      "#jhsp-card{position:fixed;z-index:100001;right:16px;top:64px;width:min(400px,calc(100vw - 16px));max-height:calc(100vh - 90px);overflow:auto;box-sizing:border-box;background:var(--bg2,#1e222d);color:var(--fg,#d1d4dc);border:1px solid var(--line,#2a2e39);border-radius:8px;box-shadow:0 10px 30px rgba(0,0,0,.45);padding:14px 16px;font:13px/1.5 -apple-system,Segoe UI,Roboto,sans-serif}" +
      "#jhsp-card .t{display:flex;justify-content:space-between;align-items:center;font-size:15px;font-weight:600}#jhsp-card .x{background:none;border:0;color:inherit;font-size:22px;line-height:1;cursor:pointer;padding:2px 8px}#jhsp-card .big{font-size:24px;font-weight:600;margin:4px 0 0}#jhsp-card .big.hot{color:" + RED + "}#jhsp-card p{margin:6px 0}#jhsp-card .q{color:" + GREY + "}" +
      "#jhsp-card table{width:100%;border-collapse:collapse;margin:8px 0;font-variant-numeric:tabular-nums}#jhsp-card th{font-weight:500;color:" + GREY + ";text-align:right;font-size:11.5px;padding:3px 0}#jhsp-card td{text-align:right;padding:4px 0;border-top:1px solid var(--line,#2a2e39)}#jhsp-card th+th,#jhsp-card td+td{padding-left:12px;white-space:nowrap}#jhsp-card th:first-child,#jhsp-card td:first-child{text-align:left}@media(max-width:640px){#jhsp-card{right:8px;left:8px;width:auto;top:56px}}";
    (D.head || D.documentElement).appendChild(s);
  }
  function isOn(id) { try { return !!(W.jhIndicatorOn && W.jhIndicatorOn(id)); } catch (e) { return false; } }
  function rowHtml(id) {
    var f = def(id), o = data(id), on = isOn(id), bad = (f.need || []).some(function (k) { return FAIL[k]; });
    var v = o ? (id === "spfail" ? fmt(f, o.now) + " / " + fmt(f, o.now2) : fmt(f, o.now)) : f.need ? (bad ? "not read" : "…") : "<span class=op>open</span>";
    return "<div class=row><button type=button class='go" + (on ? " on" : "") + "' data-id='" + id + "' aria-pressed=" + on + (f.what || o ? " title='" + esc(tip(id)) + "'" : "") + "><span class=nm>" + (on ? "✓ " : "") + esc(f.n) + "</span><span class='v" + (hot(o, f) ? " hot" : "") + "'>" + v + "</span><span class=y>" +
      (o && num(o.ago) ? fmt(f, id === "spfail" ? o.now + o.now2 - o.ago - o.ago2 : o.now - o.ago, true).replace(" pts", "") : "") + "</span></button>" + (f.what ? "<button type=button class=nfo data-nfo='" + id + "' aria-label='What is " + esc(f.n) + "'>i</button>" : "<span class=nfo></span>") + "</div>";
  }
  function menuHtml() {
    var some = GROUPS.some(function (g) { return g[1].some(isOn); });
    return (some ? "<button type=button class=off>Turn these off</button>" : "") + GROUPS.map(function (g) { return "<div class=lab><span>" + esc(g[0]) + "</span><span>vs a year ago</span></div>" + g[1].map(rowHtml).join(""); }).join("") +
      "<div class=foot>Red: in the most stressed fifth of its own past. The right column is the change from a year ago. Tested since 1996, none of these called S&amp;P 500 falls on its own in both halves; press an i for its record.</div>";
  }
  function paint() { if (!menu || !menu.classList.contains("on")) return; var y = menu.scrollTop; menu.innerHTML = menuHtml(); menu.scrollTop = y; }
  function fill() {                                // today's readings, one document after the other so the chart keeps its own pace
    var ks = []; GROUPS.forEach(function (g) { g[1].forEach(function (id) { (def(id).need || []).forEach(function (k) { if (ks.indexOf(k) < 0 && !DOC[k] && !(FAIL[k] && Date.now() - FAIL[k] < 60000)) ks.push(k); }); }); });
    var lane = function () { var k = ks.shift(); if (!k || !menu || !menu.classList.contains("on")) return; load(k).then(paint, paint).then(lane); };
    lane(); lane(); lane();
  }
  function place() { if (!btn || !menu) return; var r = btn.getBoundingClientRect(), w = menu.offsetWidth || 440; menu.style.left = Math.max(8, Math.min(r.left, W.innerWidth - w - 8)) + "px"; menu.style.top = Math.max(8, r.bottom + 4) + "px"; menu.style.maxHeight = Math.max(240, W.innerHeight - r.bottom - 16) + "px"; }
  function shutMenu() { if (menu) menu.classList.remove("on"); if (btn) btn.setAttribute("aria-expanded", "false"); }
  function open() {
    css();
    if (!menu) {
      menu = D.createElement("div"); menu.id = "jhsp-menu"; D.body.appendChild(menu);
      menu.addEventListener("click", function (e) {
        e.stopPropagation(); var q = e.target.closest ? function (s) { return e.target.closest(s); } : function () { return null; };
        var i = q("[data-nfo]"); if (i) return card(i.getAttribute("data-nfo"));
        if (q(".off")) { GROUPS.forEach(function (g) { g[1].forEach(function (id) { if (isOn(id)) W.jhToggleIndicator(id, false); }); }); return paint(); }
        var b = q("[data-id]"); if (b && W.jhToggleIndicator) { W.jhToggleIndicator(b.getAttribute("data-id")); paint(); setTimeout(paint, 80); }
      });
    }
    var m = D.getElementById("menu"); if (m) m.className = "menu";
    ["jhk-menu", "jhv-menu"].forEach(function (x) { var n = D.getElementById(x); if (n) n.classList.remove("on"); });
    menu.classList.add("on"); btn.setAttribute("aria-expanded", "true"); paint(); place(); fill();
  }
  function shut() { var c = D && D.getElementById("jhsp-card"); if (c) c.parentNode.removeChild(c); }
  function cardHtml(id) {
    var f = def(id), o = data(id), r = RECORD[id], h = "<div class=t><span>" + esc(f.n) + "</span><button type=button class=x aria-label=Close>×</button></div>";
    if (o) h += "<div class='big" + (hot(o, f) ? " hot" : "") + "'>" + esc(id === "spfail" ? fmt(f, o.now) + " / " + fmt(f, o.now2) : fmt(f, o.now)) + "</div><div class=q>" + esc((id === "spfail" ? "to deliver / to receive, " : "") + say(o.last) + (num(o.ago) ? ". A year ago " + (id === "spfail" ? fmt(f, o.ago) + " / " + fmt(f, o.ago2) : fmt(f, o.ago)) : "") + (where(o, f) ? ". " + (id === "spfail" ? "Both together: " : "") + where(o, f).replace(/^./, function (c) { return id === "spfail" ? c : c.toUpperCase(); }) : "")) + ".</div>";
    h += "<p>" + esc(f.what) + "</p>";
    if (r) {
      h += "<table><tr><th>S&amp;P 500 falls 10% or more within six months</th><th>Stressed</th><th>Usual</th></tr>";
      [[r.e, "to 2010"], [r.l, "to now"]].forEach(function (z) { if (z[0]) h += "<tr><td>" + z[0][3] + " " + z[1] + "</td><td>" + (num(z[0][0]) ? Math.round(z[0][0]) + "%" : "never there") + "</td><td>" + Math.round(z[0][1]) + "%</td></tr>"; });
      h += "</table><div class=q>Stressed means the worst fifth of its own past at the time. " + (r.v === "short" ? "One stretch only, too short to judge." : "It did not hold up in both periods: read it as a picture of stress, not as a call that a fall is coming.") + "</div>";
    }
    return h + "<p class=q>" + esc("Source: " + f.src + ". Updated " + f.every + (o ? ". Starts " + say(o.first) : "") + ".") + "</p>";
  }
  function card(id) {
    if (!D || !def(id) || !def(id).what) return; css(); shut();
    var c = D.createElement("div"); c.id = "jhsp-card"; c.setAttribute("role", "dialog"); c.setAttribute("aria-label", def(id).n); c.setAttribute("data-id", id); c.innerHTML = cardHtml(id); D.body.appendChild(c);
    c.addEventListener("click", function (e) { e.stopPropagation(); if (e.target.classList.contains("x")) shut(); });
    if (!data(id)) need(id).then(function () { var n = D.getElementById("jhsp-card"); if (n && n.getAttribute("data-id") === id) n.innerHTML = cardHtml(id); }, function () {});
  }
  function button() {
    var bar = D.getElementById("tfbar"), cur = D.getElementById("btn-spx"); if (!bar) return;
    var after = D.getElementById("btn-khalid") || D.getElementById("btn-vip") || D.getElementById("btn-ind");      // Indicators, VIP, Khalid, S&P 500
    if (after && after.parentNode !== bar) after = null;
    if (cur && bar.contains(cur)) { btn = cur; if (after && after.nextSibling !== cur) bar.insertBefore(cur, after.nextSibling); return; }
    var b = D.createElement("button"); b.className = "drop"; b.id = "btn-spx"; b.type = "button"; b.textContent = "S&P 500 ▾"; b.title = "S&P 500, credit, plumbing and risk indicators"; b.setAttribute("aria-expanded", "false");
    b.onclick = function (e) { e.stopPropagation(); if (menu && menu.classList.contains("on")) shutMenu(); else open(); };
    if (after) bar.insertBefore(b, after.nextSibling); else bar.appendChild(b);
    btn = b;
  }
  var api = { version: VERSION, ids: Object.keys(DEF), def: def, groups: GROUPS, record: RECORD, draw: draw, data: data, need: need, tip: tip, places: places, mapBars: mapBars, menuHtml: menuHtml, cardHtml: cardHtml, fmt: fmt, card: card, open: open, close: function () { shutMenu(); shut(); }, reads: reads,
    _set: function (docs) { DATA = {}; Object.keys(docs).forEach(function (k) { DOC[k] = docs[k]; }); } };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  if (!D) return;
  if (W.JHSpx) return;
  W.JHSpx = api;
  D.addEventListener("click", function (e) {
    var c = D.getElementById("jhsp-card"); if (c && !c.contains(e.target)) shut();
    if (menu && menu.classList.contains("on") && !menu.contains(e.target) && !(btn && btn.contains(e.target))) shutMenu();
  });
  D.addEventListener("click", function (e) {           // the "S&P 500" line inside the Indicators list
    var x = e.target && e.target.closest && e.target.closest("[data-spx-box]"); if (!x) return;
    e.preventDefault(); e.stopPropagation(); button(); if (btn) open();
  }, true);
  D.addEventListener("keydown", function (e) { if (e.key === "Escape") { if (D.getElementById("jhsp-card")) shut(); else shutMenu(); } });
  var seen = null;
  function tick() {
    var bar = D.getElementById("tfbar"); if (!bar) return; css(); button();
    if (seen !== bar && typeof MutationObserver === "function") { seen = bar; new MutationObserver(button).observe(bar, { childList: true }); }
  }
  function boot() {
    tick(); setInterval(tick, 1500);
    if (Array.isArray(W.OSC)) W.OSC.forEach(function (o) { if (o.k === "spxb" && o.on) again(o.id); });      // windows kept from the last visit, painted before this file came
  }
  if (D.readyState === "loading") D.addEventListener("DOMContentLoaded", boot); else boot();
})();
