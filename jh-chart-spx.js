/* jh-chart-spx.js 2.1.2 (2027-01-01) - the "S&P 500" drop box on chart.html's top bar, and the windows it opens.
   Khalid, Dec 30 2026 15:23 UTC: "I like the sp500 earnings breadth and growth indictator on my chart add more sp 500 indicator to my
   chart under a drop box sp500 also add ccc semi worst indicator there and financial conditions indicator and us treasuries total fails
   to deliver and fails to receive and any n plumbing and risk indicator there".

   1.1.0, his 16:41 and 16:42 UTC words: "also add indicators smilar to sp500 shiller pe ratio and sp500 ps ratio and ither important
   ratios also add indicators for sp500 total companies profits and other indicators gauging the performance of the comoanies profit wise
   in the sp500", "Also indicators for stocks above 200 ma and below 200 , stocks at all time.high, stocks at all time lows and any other
   important metrics like that": the index as one company (data/sp500-money.json, by week since 1998 over the members of each day, reports
   as first filed), Shiller's file since 1871, the Fed's market value of US companies, and how high or low the members stand
   (data/sp500-levels.json, daily since 1998). Both documents: aws/shared/sharadar_index.py. Groups open and close, and there is a search.

   1.2.0, his Dec 31 2026 00:33 UTC words: "Now add color tag to sp500 with ref tagged indicators moved to top" (read as red): the marker
   color tags of the Khalid menu (jh-chart-khalid-tags.js, one store for both menus, kept for all his devices). Tagged ones leave their
   group and stand at the very top: red first, then yellow, green, orange, in both menus, the newest first inside a color.

   2.0.0, his Dec 31 2026 11:12 UTC words: "Keep adding popula tools and metrics that  hedge funds and institutions use to predict direction
   of future sp500 moves": 50 more windows, worked out once a day by scripts/spx_direction (a free GitHub machine) from public files and
   documents JustHodl already writes. data/sp500-direction.json holds today's readings and the tested record of EVERY gauge in the box: is
   the S&P 500 higher after 1, 3, 6 and 12 months the more hopeful a reading is, on 1996-2010 and again since 2011; the ones that held up
   best stand in the first group. One gauge's history is read only when its window or its i is opened. Averaging them all did not call the
   direction better since 2011 than the best ones alone, so there is no combined line.

   2.1.0, his Jan 1 2027 01:07 UTC words: "there has to be a better way to see early trend reversal on these indicators": the windows mark
   their turns (jh-chart-indturn.js, drawn through jh-chart-indyoy.js), and the list opens with the ones whose year change is turning now
   (data/sp500-direction/turns.json, worked out every day with the same file, so the list and the windows say the same).

   One button, right beside Indicators: groups of rows, each row with today's reading and its change from a year ago, one press switches its
   window on or off, the i says what it is, where it comes from, how far back it goes and what the S&P 500 did after its worst readings.
   The windows with an engine entry sp... (k spxb) are drawn here; the rest of the list are windows the chart already had.
   Nothing is computed on a server for this file: it reads documents other JustHodl engines already write every day (earnings growth,
   plumbing gauges, New York Fed dealer fails, crisis score, alarm board, S&P 500 breadth) and the FRED series and S&P 500 prices the
   chart already reads. A reading stands from the day it is for (a month's from its last day), so a bar never sees a later one.
   RECORD: one question for all, "does the S&P 500 fall 10% or more within six months after a reading in the most stressed fifth of the
   indicator's own past?", asked on 1996-2010 and again on 2011 to Dec 29 2026 with scripts/khalid_ind/trial.py's rules (readings only
   from the day they were out). Of 62 questions two leaned right in both periods, by little (stocks under their 50-day average, US stocks against the economy).
   jh-reskin-skip: red means stressed here and the colors follow the page's own variables otherwise. */
(function () {
  "use strict";
  var VERSION = "2.1.2", PROXY = "https://justhodl-data-proxy.raafouis.workers.dev", DAY = 86400;
  var RED = "#ef5350", GREEN = "#26a69a", AMBER = "#f0b429", BLUE = "#42a5f5", CYAN = "#4fc3f7", GREY = "#868b99", GUIDE = "rgba(150,150,150,.5)";
  var W = typeof window !== "undefined" ? window : null, D = W ? W.document : null;
  /* [share of days followed by a 10% fall, the usual share, separate times, first year tested, right order of 100] */
  var RECORD = {"spbeat":{"v":"none","e":[50.0,34.9,2,1999,76],"l":[null,21.4,0,2011,44]},"sprev":{"v":"none","e":[33.8,34.9,3,1999,61],"l":[5.5,21.4,4,2011,33]},"spsec":{"v":"none","e":[42.6,34.9,3,1999,51],"l":[0.6,21.4,2,2011,35]},"spmar":{"v":"none","e":[59.0,30.8,1,1996,81],"l":[null,21.4,0,2011,56]},"sperp":{"v":"none","e":[30.8,30.8,3,1996,57],"l":[null,21.4,0,2011,49]},"sppe":{"v":"none","e":[32.0,30.8,2,1996,58],"l":[22.9,21.4,3,2011,50]},"spdd":{"v":"none","e":[35.3,30.8,3,1996,58],"l":[0.9,21.4,3,2011,53]},"sp200":{"v":"none","e":[70.0,30.8,7,1996,77],"l":[21.0,21.4,8,2011,58]},"speqw":{"v":"none","e":[77.4,40.7,1,2006,81],"l":[16.1,21.4,2,2011,52]},"spccc":{"v":"none","e":[69.0,37.6,3,2000,82],"l":[0.0,21.4,2,2011,43]},"sphy":{"v":"none","e":[63.8,37.6,3,2000,83],"l":[null,21.4,1,2011,49]},"spfci":{"v":"none","e":[66.5,30.8,1,1996,76],"l":[null,21.4,0,2011,49]},"spfsi":{"v":"none","e":[51.1,33.1,5,1997,78],"l":[5.3,21.4,8,2011,52]},"spfail":{"v":"none","e":[30.5,30.8,8,1996,53],"l":[18.9,21.4,7,2011,48]},"spplm":{"v":"none","e":[75.4,37.6,4,2000,72],"l":[22.7,21.4,6,2011,56]},"sprepo":{"v":"none","e":[40.2,34.2,7,2001,47],"l":[21.7,21.4,12,2011,53]},"spbill":{"v":"none","e":[35.0,28.7,1,2004,61],"l":[27.1,21.4,9,2011,51]},"spcurve":{"v":"none","e":[32.5,34.7,7,1999,56],"l":[20.6,21.4,5,2011,46]},"spres":{"v":"short","e":null,"l":[100.0,21.1,1,2013,64]},"spvix":{"v":"none","e":[33.7,30.8,5,1996,64],"l":[17.8,21.4,16,2011,53]},"spcri":{"v":"none","e":[65.1,30.9,2,2005,86],"l":[24.1,21.4,8,2011,58]},"spstress":{"v":"none","e":[56.9,34.7,6,1999,80],"l":[21.4,21.4,9,2011,55]},"spliqs":{"v":"none","e":[56.0,38.7,5,2000,70],"l":[25.2,21.4,7,2011,48]},"xeps":{"v":"none","e":[45.8,34.9,3,1999,63],"l":[4.1,21.4,4,2011,24]},"spni":{"v":"none","e":[40.7,23.4,1,2003,74],"l":[0.0,21.4,1,2011,38]},"speps":{"v":"none","e":[59.6,30.8,2,1996,68],"l":[3.8,21.4,3,2011,34]},"sprvt":{"v":"none","e":[14.5,23.4,2,2003,64],"l":[13.7,21.4,4,2011,33]},"spnm":{"v":"none","e":[33.5,28.5,2,2002,66],"l":[null,21.4,0,2011,35]},"spom":{"v":"none","e":[38.8,28.5,2,2002,58],"l":[0.0,21.4,1,2011,42]},"spgm":{"v":"none","e":[29.8,28.5,4,2002,54],"l":[null,21.4,0,2011,39]},"sproe":{"v":"none","e":[33.8,28.5,2,2002,65],"l":[0.0,21.4,1,2011,38]},"sprec":{"v":"none","e":[35.8,28.5,2,2002,76],"l":[11.5,21.4,7,2011,36]},"sploss":{"v":"none","e":[36.2,28.5,2,2002,70],"l":[0.0,21.4,1,2011,35]},"sptop":{"v":"none","e":[38.5,28.5,2,2002,65],"l":[15.9,21.4,3,2011,49]},"spfcf":{"v":"none","e":[0.0,23.4,3,2003,29],"l":[14.4,21.4,4,2011,50]},"spbb":{"v":"none","e":[39.9,23.4,1,2003,71],"l":[1.4,21.4,3,2011,30]},"spcapx":{"v":"none","e":[15.8,23.4,2,2003,49],"l":[0.0,21.4,2,2011,41]},"spnd":{"v":"none","e":[59.3,28.5,1,2002,56],"l":[13.3,21.4,3,2011,50]},"spic":{"v":"none","e":[61.5,28.5,1,2002,57],"l":[null,21.4,1,2011,48]},"spcape":{"v":"none","e":[30.6,30.8,2,1996,46],"l":[22.2,21.4,2,2011,61]},"spps":{"v":"none","e":[null,28.5,0,2002,26],"l":[23.7,21.4,1,2011,57]},"sppb":{"v":"none","e":[null,28.5,0,2002,22],"l":[24.8,21.4,1,2011,58]},"spev":{"v":"none","e":[69.1,28.5,2,2002,54],"l":[27.4,21.4,5,2011,55]},"sppf":{"v":"none","e":[null,28.5,0,2002,34],"l":[21.6,21.4,5,2011,54]},"spmed":{"v":"none","e":[99.0,28.5,1,2002,42],"l":[20.3,21.4,4,2011,53]},"spdy":{"v":"none","e":[30.0,30.8,2,1996,46],"l":[21.4,21.4,1,2011,61]},"spby":{"v":"none","e":[40.0,28.5,2,2002,42],"l":[0.0,21.4,2,2011,53]},"spab":{"v":"none","e":[65.6,30.5,4,2001,76],"l":[21.1,21.4,10,2011,56]},"spab5":{"v":"held","e":[45.8,34.0,11,2001,61],"l":[24.0,21.4,19,2011,58]},"spath":{"v":"none","e":[45.9,35.2,1,2001,67],"l":[19.9,21.4,16,2011,53]},"spatl":{"v":"none","e":[64.3,35.2,10,2001,59],"l":[29.2,21.4,16,2011,49]},"spnear":{"v":"none","e":[48.1,35.2,5,2001,72],"l":[13.5,21.4,10,2011,52]},"spbear":{"v":"none","e":[51.5,30.4,2,2002,73],"l":[14.5,21.4,6,2011,51]},"spfall":{"v":"none","e":[51.2,30.4,2,2002,71],"l":[16.5,21.4,8,2011,52]},"spup":{"v":"none","e":[55.1,30.4,3,2002,74],"l":[12.9,21.4,6,2011,43]},"spgc":{"v":"none","e":[64.8,30.5,3,2001,76],"l":[16.0,21.4,6,2011,52]},"spus":{"v":"none","e":[72.0,30.5,5,2001,71],"l":[29.1,21.4,9,2011,58]},"spush":{"v":"none","e":[48.2,30.4,4,2002,67],"l":[26.4,21.4,11,2011,56]},"spbuf":{"v":"hint","e":[32.4,30.8,2,1996,52],"l":[21.8,21.4,1,2011,63]},"spq":{"v":"none","e":[41.5,30.8,1,1996,54],"l":[21.1,21.4,3,2011,56]}};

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
    mo: { url: "/data/sp500-money.json" }, lv: { url: "/data/sp500-levels.json" },
    NCBEILQ027S: { fred: 1 }, TNWMVBSNNCB: { fred: 1 }, GDP: { fred: 1 }, NFCI: { fred: 1 }, ANFCI: { fred: 1 }, STLFSI4: { fred: 1 }, VIXCLS: { fred: 1 }, "^GSPC": { px: 1, long: 1 }, RSP: { px: 1 }, SPY: { px: 1 }
  };
  SRC.dr = { url: "/data/sp500-direction.json" }; SRC.tn = { url: "/data/sp500-direction/turns.json" };
  function srcOf(k) { return SRC[k] || (k.slice(0, 3) === "dg." ? { url: "/data/sp500-direction/" + k.slice(3) + ".json" } : null); }
  var DOC = {}, WAIT = {}, FAIL = {};
  function closes(b) { var o = []; (b || []).forEach(function (x) { if (x && num(x.close) && x.close > 0) { var t = typeof x.time === "number" ? x.time : sec(String(x.time).slice(0, 10)); o.push([Math.floor(t / DAY) * DAY, x.close]); } }); return o; }
  function bars(k) { return W.jhKlines ? Promise.resolve(W.jhKlines(k, "1d")).then(function (b) { var o = closes(b); if (o.length < 250) throw new Error("few bars"); return o; }) : Promise.reject(new Error("the chart is not up yet")); }
  function read(k) {
    var s = srcOf(k);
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
  function col(d, k, name) { var j = d[k].cols.indexOf(name); return function (row) { return row[j]; }; }
  /* the index as one company, a reading a week; how(row value, ...) over the named columns */
  function money(names, how, two) {
    return function (d) {
      var g = names.map(function (n) { return col(d, "mo", n); }), o = { t: [], v: [], w: two ? [] : undefined };
      d.mo.rows.forEach(function (row) {
        var x = g.map(function (q) { return q(row); }); if (!x.every(num)) return;
        if (row[2] < 0.8 * row[1]) return;                                              // the first months, when many members' reports are missing
        o.t.push(sec(row[0])); o.v.push(how ? how.apply(null, x) : x[0]); if (two) o.w.push(two.apply(null, x));
      });
      return o;
    };
  }
  function levels(name, of, two, base) {                            // base: how many it is counted among, nothing under 100
    return function (d) {
      var a = col(d, "lv", name), b = of && col(d, "lv", of), n = (base || of) && col(d, "lv", base || of), o = { t: [], v: [], c: [], w: two ? [] : undefined };
      d.lv.rows.forEach(function (row) { var x = a(row), y = b ? b(row) : 1; if (!num(x) || !num(y) || (n && !(n(row) >= 100))) return; o.t.push(sec(row[0])); o.v.push(two ? two[0](x, y) : b ? x / y * 100 : x); o.c.push(x); if (two) o.w.push(two[1](x, y)); });
      return o;
    };
  }
  /* Shiller's file, a reading a month: [month, price, 12-month earnings, 12-month dividend, ten-year P/E]. The newest months have no
     earnings yet: known = what was out by then, three months after the month it is for. */
  function shiller(how) { return function (d) { var S = d.mo.shiller || []; return pairs(S.map(function (x, i) { var v = how(x, S, i); return [monthEnd(x[0]), num(v) ? v : NaN]; })); }; }
  function known(S, i, k, lag) { for (var j = i - lag; j >= Math.max(0, i - lag - 9); j--) if (num(S[j][k])) return S[j][k]; return NaN; }
  function quarterEnd(t) { var x = new Date(t * 1000); return Math.min(Date.UTC(x.getUTCFullYear(), x.getUTCMonth() + 3, 0) / 1000, today()); }
  function overGdp(low, scale) { return function (d) { var m = {}; d[low].forEach(function (x) { m[x[0]] = x[1]; }); return pairs(d.NCBEILQ027S.map(function (x) { return [quarterEnd(x[0]), num(m[x[0]]) && m[x[0]] > 0 ? x[1] / m[x[0]] * scale : NaN]; })); }; }
  function pick(x) { return function (y, z) { return x ? z : y; }; }
  function weekly(k, get) { return function (d) { var x = get(d[k]) || []; return pairs((d[k].weeks || []).map(function (w, i) { return [sec(w), x[i]]; })); }; }

  /* one gauge's own file: the first day, the days to each next one, the readings, and what is weighed where that is another line */
  function own(id) {
    return function (d) {
      var x = d["dg." + id], o = { t: [], v: x.v.slice() }, t = x.d;
      o.t.push(t * DAY); x.g.forEach(function (g) { t += g; o.t.push(t * DAY); });
      if (x.j) o.judge = x.j.slice();
      return o;
    };
  }

  /* bad: +1 a high reading is the stressed side, -1 a low one. guide: lines worth seeing. */
  var EGS = "JustHodl's earnings growth engine, every member as the index stood that month", ICE = "ICE BofA index from FRED, kept by JustHodl since 1996", PLUMB = "JustHodl's plumbing gauges engine",
    BANKS = "JustHodl's sum over the members of each week, from your Sharadar history of reports as first filed", NOBANK = ". Banks and insurers are left out, the measure means nothing for them", SHIL = "Robert Shiller's monthly S&P 500 file",
    LV = "JustHodl's count over the members of each day, from your Sharadar price history", ALL = ". Closes before 1998 come from Yahoo; older stocks that have since left the market have none, so they are not counted, which makes the early years look a little better than they were";
  var DEF = {
    /* ---- profits */
    spni: { n: "Total profits, all companies", trend: 1, need: ["mo"], get: money(["ni"], function (x) { return x / 1000; }), pre: "$", post: "bn", u: "", d: 0, bad: -1, c: GREEN, every: "weekly", src: BANKS, what: "What all S&P 500 companies earned together over their last four quarters, after tax, as each first reported it. The list of companies is the one of that week." },
    speps: { n: "Earnings per share of the index", trend: 1, need: ["mo"], get: shiller(function (x) { return x[2]; }), pre: "$", u: "", d: 0, bad: -1, c: GREEN, every: "monthly, about a quarter behind", src: SHIL, what: "The S&P 500's reported earnings for one share of the index over twelve months, back to 1871." },
    sprvt: { n: "Total sales, all companies", trend: 1, need: ["mo"], get: money(["rev"], function (x) { return x / 1e6; }), pre: "$", post: "tn", u: "", d: 2, bad: -1, c: CYAN, every: "weekly", src: BANKS, what: "What all S&P 500 companies sold together over their last four quarters." },
    spnm: { n: "Net profit margin", need: ["mo"], get: money(["nm"]), u: "%", d: 1, bad: -1, c: AMBER, every: "weekly", src: BANKS, what: "What S&P 500 companies keep of each dollar of sales after all costs and taxes." },
    spom: { n: "Operating margin", need: ["mo"], get: money(["omx"]), u: "%", d: 1, bad: -1, c: AMBER, every: "weekly", src: BANKS + NOBANK, what: "What is left of each dollar of sales after the costs of running the business, before interest and taxes." },
    spgm: { n: "Gross margin", need: ["mo"], get: money(["gmx"]), u: "%", d: 1, bad: -1, c: AMBER, every: "weekly", src: BANKS + NOBANK, what: "What is left of each dollar of sales after the direct cost of the goods and services. It shows whether companies can raise prices with their costs." },
    sproe: { n: "Return on equity", need: ["mo"], get: money(["roe"]), u: "%", d: 1, bad: -1, c: AMBER, every: "weekly", src: BANKS, what: "A year's profits as a share of the money shareholders have in the companies." },
    sprec: { n: "Companies with record profits", need: ["mo"], get: money(["rec", "recn"], function (a, b) { return b >= 100 ? a / b * 100 : NaN; }), u: "%", d: 0, bad: -1, c: GREEN, hist: 1, every: "weekly", src: BANKS, what: "Share of S&P 500 companies whose last four quarters are the most they have earned since at least 1998. Counted for companies with three years of reports or more." },
    sploss: { n: "Companies losing money", need: ["mo"], get: money(["loss"]), u: "", d: 0, bad: 1, c: AMBER, hist: 1, every: "weekly", src: BANKS, what: "How many S&P 500 companies lost money over their last four quarters." },
    sptop: { n: "Ten biggest earners' share of profits", need: ["mo"], get: money(["top10"]), u: "%", d: 1, bad: 1, c: CYAN, every: "weekly", src: BANKS, what: "How much of all S&P 500 profits come from the ten most profitable companies. High means the index leans on a few." },
    spfcf: { n: "Total free cash flow", trend: 1, need: ["mo"], get: money(["fcfx"], function (x) { return x / 1000; }), pre: "$", post: "bn", u: "", d: 0, bad: -1, c: GREEN, every: "weekly", src: BANKS + NOBANK, what: "Cash the companies had left after running the business and paying for new plants and equipment, last four quarters. Harder to dress up than profits." },
    spbb: { n: "Buybacks and dividends", trend: 1, need: ["mo"], get: money(["bb", "div"], function (a) { return a / 1000; }, function (a, b) { return b / 1000; }), pre: "$", post: "bn", u: "", d: 0, bad: -1, c: BLUE, c2: GREEN, two: ["Buybacks", "Dividends"], sum: 1, every: "weekly", src: BANKS, what: "Cash S&P 500 companies gave back to shareholders over their last four quarters: shares bought back (less new shares sold) and dividends." },
    spcapx: { n: "Investment in plants and equipment", trend: 1, need: ["mo"], get: money(["capx"], function (x) { return x / 1000; }), pre: "$", post: "bn", u: "", d: 0, bad: -1, c: CYAN, every: "weekly", src: BANKS + NOBANK, what: "What the companies spent on buildings, machines and computers over their last four quarters." },
    spnd: { n: "Net debt against yearly earnings", need: ["mo"], get: money(["ndx"]), u: "x", d: 2, bad: 1, c: AMBER, every: "weekly", src: BANKS + NOBANK, what: "Debt less cash, in years of operating earnings (EBITDA). Higher means the companies lean more on lenders." },
    spic: { n: "Interest cover", need: ["mo"], get: money(["icx"]), u: "x", d: 1, bad: -1, c: AMBER, every: "weekly", src: BANKS + NOBANK, what: "How many times over operating profits pay the interest bill. Lower means higher rates are biting." },
    /* ---- valuation */
    spcape: { n: "Shiller P/E (CAPE)", need: ["mo"], get: shiller(function (x) { return x[4]; }), u: "x", d: 1, bad: 1, c: AMBER, every: "monthly", src: SHIL, what: "The S&P 500's price over its average earnings of the last ten years, after inflation. The long average keeps one bad or great year from distorting it. Its ten-year return forecast is under Indicators, CAPE valuation." },
    spps: { n: "Price to sales (P/S)", need: ["mo"], get: money(["ps"]), u: "x", d: 2, bad: 1, c: AMBER, every: "weekly", src: BANKS, what: "The market value of all S&P 500 companies over their last four quarters of sales. Sales are harder to bend than profits." },
    sppb: { n: "Price to book (P/B)", need: ["mo"], get: money(["pb"]), u: "x", d: 2, bad: 1, c: AMBER, every: "weekly", src: BANKS, what: "Market value over the companies' own capital, what they own less what they owe." },
    spev: { n: "Company value to EBITDA (EV/EBITDA)", need: ["mo"], get: money(["evx"]), u: "x", d: 1, bad: 1, c: AMBER, every: "weekly", src: BANKS + NOBANK, what: "Market value plus net debt, over yearly earnings before interest, taxes and wear and tear. It compares companies fairly whatever their debt." },
    sppf: { n: "Price to free cash flow", need: ["mo"], get: money(["pfcfx"]), u: "x", d: 1, bad: 1, c: AMBER, every: "weekly", src: BANKS + NOBANK, what: "Market value over the cash left after running the business and investing in it." },
    spmed: { n: "P/E of the middle company", need: ["mo"], get: money(["pemed"]), u: "x", d: 1, bad: 1, c: AMBER, every: "weekly", src: BANKS, what: "Half of the S&P 500 companies are cheaper than this, half are dearer. The giants do not move it, so it shows whether stocks in general are dear." },
    spdy: { n: "Dividend yield", need: ["mo"], get: shiller(function (x, S, i) { var v = num(x[3]) ? x[3] : known(S, i, 3, 1); return v / x[1] * 100; }), u: "%", d: 2, bad: -1, c: GREEN, every: "monthly", src: SHIL, what: "Yearly dividends as a share of the price, back to 1871. A low yield means stocks are dear." },
    spby: { n: "Buyback plus dividend yield", need: ["mo"], get: money(["by", "dy"], function (a, b) { return a + b; }), u: "%", d: 2, bad: -1, c: GREEN, every: "weekly", src: BANKS, what: "All cash given back to shareholders over a year, buybacks and dividends, as a share of market value." },
    spbuf: { n: "US stocks against the economy (Buffett)", need: ["NCBEILQ027S", "GDP"], get: overGdp("GDP", 0.1), u: "%", d: 0, bad: 1, c: CYAN, guide: [100], every: "quarterly, out ten weeks later", src: "Federal Reserve Z.1 (NCBEILQ027S) and US GDP, from FRED", what: "The market value of US companies outside finance as a share of a year's output of the whole economy. All US companies, not only the S&P 500." },
    spq: { n: "Market value against assets (Tobin's Q)", need: ["NCBEILQ027S", "TNWMVBSNNCB"], get: overGdp("TNWMVBSNNCB", 1), u: "x", d: 2, bad: 1, c: CYAN, guide: [1], every: "quarterly, out ten weeks later", src: "Federal Reserve Z.1 (NCBEILQ027S, TNWMVBSNNCB), from FRED", what: "What the stock market pays for US companies outside finance over what their assets are worth less debts. Above 1, buying the shares costs more than building the companies again." },
    /* ---- how many stocks */
    spab: { n: "Stocks above and below their 200-day average", tell: "above", need: ["lv"], get: levels("a200", "n200", [pick(0), function (x, y) { return y - x; }]), u: "", d: 0, bad: -1, c: GREEN, c2: RED, two: ["Above", "Below"], every: "daily", src: LV, what: "How many S&P 500 stocks closed above their own average of the last 200 trading days, and how many below. In percent, with its tested bottom signal, it is under Indicators, Market breadth." },
    spab5: { n: "Stocks above and below their 50-day average", need: ["lv"], get: levels("a50", "n50", [pick(0), function (x, y) { return y - x; }]), u: "", d: 0, bad: -1, c: GREEN, c2: RED, two: ["Above", "Below"], every: "daily", src: LV, what: "The same count against each stock's average of the last 50 trading days, so it turns sooner." },
    spath: { n: "Stocks at an all-time high", cnt: 1, calm: 1, need: ["lv"], get: levels("ath", "kn"), u: "%", d: 1, bad: -1, c: GREEN, hist: 1, every: "daily", src: LV + ALL, what: "S&P 500 stocks that closed higher that day than ever before, after splits. The line is their share of the members whose whole price history is known." },
    spatl: { n: "Stocks at an all-time low", cnt: 1, need: ["lv"], get: levels("atl", "kn"), u: "%", d: 1, bad: 1, c: RED, hist: 1, every: "daily", src: LV + ALL, what: "S&P 500 stocks that closed lower that day than ever before, after splits. It is almost always near zero and jumps in crashes." },
    spnear: { n: "Stocks within 5% of their all-time high", cnt: 1, need: ["lv"], get: levels("near", "kn"), u: "%", d: 0, bad: -1, c: GREEN, every: "daily", src: LV + ALL, what: "Steadier than the count of new highs: how many S&P 500 stocks stand at their highest close ever or less than 5% under it." },
    spbear: { n: "Stocks down 20% or more", cnt: 1, need: ["lv"], get: levels("dn20", "n1y"), u: "%", d: 0, bad: 1, c: RED, every: "daily", src: LV, what: "S&P 500 stocks 20% or more under their highest close of the last year: in a bear market of their own, whatever the index does." },
    spfall: { n: "Fall of the middle stock from its high", need: ["lv"], get: levels("med", null, null, "n1y"), u: "%", d: 1, bad: -1, c: BLUE, guide: [-20], every: "daily", src: LV, what: "Half of the S&P 500 stocks are further than this under their highest close of the last year. Set it beside the index's own fall." },
    spup: { n: "Stocks higher than a year ago", cnt: 1, need: ["lv"], get: levels("up1y", "n1y"), u: "%", d: 0, bad: -1, c: GREEN, guide: [50], every: "daily", src: LV, what: "S&P 500 stocks worth more than a year before, dividends included." },
    spgc: { n: "Stocks in an uptrend (50-day over 200-day)", cnt: 1, need: ["lv"], get: levels("gc", "n200"), u: "%", d: 0, bad: -1, c: GREEN, guide: [50], every: "daily", src: LV, what: "S&P 500 stocks whose 50-day average is above their 200-day average (after a golden cross). It turns later than prices." },
    spus: { n: "All US stocks above their 200-day average", cnt: 1, need: ["lv"], get: levels("u200", "un200"), u: "%", d: 0, bad: -1, c: CYAN, guide: [50], every: "daily", src: LV, what: "The whole market, not only the S&P 500: every US common stock with 200 days of prices, those that later left the market included." },
    spush: { n: "All US stocks: 52-week highs and lows", need: ["lv"], get: levels("unh", "unl", [pick(0), pick(1)], "un1y"), u: "", d: 0, bad: -1, c: GREEN, c2: RED, two: ["New highs", "New lows"], every: "daily", src: LV, what: "How many US common stocks closed at their highest and at their lowest of the last year, the whole market." },
    spbeat: { n: "Companies beating forecasts", need: ["eg"], get: monthly("beat"), u: "%", d: 1, bad: -1, c: GREEN, every: "monthly", src: EGS, what: "Share of S&P 500 companies whose quarterly report in the last three months beat what analysts expected." },
    sprev: { n: "Sales breadth: growing minus falling", need: ["eg"], get: monthly("rev_net"), u: " pts", d: 0, bad: -1, c: GREEN, hist: 1, guide: [0], every: "monthly", src: EGS, what: "Share of S&P 500 companies whose sales are growing minus the share whose sales are falling, over their last four quarters." },
    spsec: { n: "Sectors with growing earnings", need: ["eg"], get: sectors, u: " of 11", d: 0, bad: -1, c: GREEN, hist: 1, every: "monthly", src: EGS, what: "How many S&P 500 sectors have more companies with growing earnings than with falling ones. Real estate counts from 2003." },
    spmar: { n: "Profits of all US companies, % of GDP", need: ["eg"], get: monthly("margin"), u: "%", d: 1, bad: -1, c: AMBER, every: "quarterly", src: "US Commerce Department (BEA) through JustHodl's earnings growth engine", what: "All US companies' profits after tax as a share of the economy (GDP). It covers the whole country, not only the S&P 500." },
    sperp: { n: "Earnings yield minus the 10-year", need: ["eg"], get: monthly("erp"), u: " pts", d: 1, bad: -1, c: CYAN, guide: [0], every: "monthly", src: "Shiller's earnings file and the Treasury's 10-year yield, through JustHodl's earnings growth engine", what: "What the S&P 500 earns on its price minus what a 10-year Treasury pays. Below zero, the Treasury pays more than stocks earn." },
    sppe: { n: "Price to earnings (P/E)", need: ["mo"], get: shiller(function (x, S, i) { var e = known(S, i, 2, 3); return e > 0 ? x[1] / e : NaN; }), u: "x", d: 1, bad: 1, c: AMBER, every: "monthly", src: SHIL, what: "The S&P 500's price over its last twelve months of reported earnings, as known three months later, back to 1871. It jumps in recessions, when earnings collapse (2009)." },
    spdd: { n: "Fall from its record high", need: ["^GSPC"], get: fromHigh, u: "%", d: 1, bad: -1, c: BLUE, area: 1, guide: [-10, -20], every: "daily", src: "S&P 500 daily closes, the chart's own", what: "How far the S&P 500 stands under its highest close so far. 10% is called a correction, 20% a bear market." },
    sp200: { n: "Distance from its 200-day average", need: ["^GSPC"], get: from200, u: "%", d: 1, bad: -1, c: BLUE, guide: [0], every: "daily", src: "S&P 500 daily closes, the chart's own", what: "How far the S&P 500 is above or below its average close of the last 200 trading days." },
    speqw: { n: "Average stock against the index", calm: 1, need: ["RSP", "SPY"], get: equalWeight, u: "", d: 1, bad: -1, c: GREEN, every: "daily", src: "Closes of the RSP and SPY funds, the chart's own", what: "The equal-weight S&P 500 (every company the same size) over the normal one, May 2003 = 100. Falling means a few giants carry the index." },
    spccc: { n: "CCC bonds: yield to worst", need: ["pg"], get: gauge("ccc_ytw"), u: "%", d: 2, bad: 1, c: AMBER, every: "daily", src: "ICE BofA CCC & Lower US High Yield Index, semi-annual yield to worst (FRED BAMLH0A3HYCSYTW), kept by JustHodl since 1996", what: "What the weakest US companies' bonds pay if they are repaid on the worst date for the holder. It rises first when lenders fear defaults." },
    sphy: { n: "High yield bonds: yield to worst", need: ["pg"], get: gauge("hy_ytw"), u: "%", d: 2, bad: 1, c: AMBER, every: "daily", src: ICE + " (BAMLH0A0HYM2SYTW)", what: "The same measure for all US high yield (junk) bonds." },
    spfci: { n: "Financial conditions (Chicago Fed)", need: ["NFCI", "ANFCI"], get: function (d) { return second(pairs(d.NFCI), d.ANFCI); }, u: "", d: 2, bad: 1, c: CYAN, c2: "rgba(240,180,41,.75)", two: ["Conditions", "Adjusted"], guide: [0], every: "weekly", src: "Chicago Fed's National Financial Conditions Index, from FRED (NFCI, ANFCI)", what: "105 measures of money, debt and stock markets and banks in one number. Above 0 is tighter than the average since 1971, below 0 is looser. The Chicago Fed revises its past a little every week. The thin line takes out what the economy alone explains." },
    spfsi: { n: "Financial stress (St. Louis Fed)", need: ["STLFSI4"], get: function (d) { return pairs(d.STLFSI4); }, u: "", d: 2, bad: 1, c: CYAN, guide: [0], every: "weekly", src: "St. Louis Fed Financial Stress Index, from FRED (STLFSI4)", what: "18 interest rates, spreads and volatility measures in one number. Above 0 is more stress than usual." },
    spfail: { n: "Treasury fails to deliver and to receive", add: 1, need: ["df"], get: fails, u: "", pre: "$", post: "bn", d: 0, bad: 1, c: RED, c2: BLUE, two: ["To deliver", "To receive"], every: "weekly, out eight days later", src: "New York Fed primary dealer statistics, through JustHodl's fails to deliver engine", what: "US Treasuries the big dealers failed to hand over, and failed to get, all maturities and TIPS together. A week's figure adds up each day's open fails. High means bonds are scarce or the plumbing is jammed." },
    spplm: { n: "Plumbing gauges above normal", need: ["pg"], get: gaugesOn, u: "%", d: 0, bad: 1, c: AMBER, hist: 1, every: "monthly", src: PLUMB + ", 23 gauges (fewer in the early years)", what: "Of all the funding, Treasury, credit and dealer gauges with a record in that month, the share that stood above its own normal." },
    sprepo: { n: "Repo rate over the Fed's target", need: ["pg"], get: gauge("repo_spike"), u: " bp", d: 1, bad: 1, c: CYAN, guide: [15], every: "daily", src: "New York Fed and the Fed's target, through " + PLUMB, what: "What it costs to borrow cash overnight against Treasuries, over the Fed's target. A spike means cash is short (Sep 17 2019: 312 bp)." },
    spbill: { n: "4-week bill against the Fed's target", need: ["pg"], get: gauge("bill4w"), u: " bp", d: 1, bad: -1, c: CYAN, guide: [0], every: "daily", src: "US Treasury and the Fed's target, through " + PLUMB, what: "The 4-week Treasury bill's yield minus the Fed's target. Far below zero means a rush into the safest thing there is (Aug 2007, 2008)." },
    spcurve: { n: "Treasury market dislocation", need: ["pg"], get: gauge("curve_fit"), u: " bp", d: 1, bad: 1, c: AMBER, every: "daily", src: "US Treasury yields, through " + PLUMB, what: "How far Treasury yields stand from one smooth curve. It widens when dealers and funds can no longer iron out odd prices." },
    spres: { n: "Bank reserve scarcity (New York Fed)", need: ["pg"], get: gauge("rde"), u: "", d: 2, bad: -1, c: AMBER, guide: [0], every: "weekly", src: "New York Fed reserve demand elasticity, through " + PLUMB, what: "How much money market rates move when banks' reserves change. Near 0 reserves are plenty; the further below, the scarcer they are. The New York Fed has no figure before 2010." },
    spliqs: { n: "Liquidity strain score", need: ["ab"], get: weekly("ab", function (d) { return ((d.blocks || {}).liquidity || {}).score; }), u: " of 100", d: 0, bad: 1, c: AMBER, guide: [85], every: "weekly", src: "JustHodl's alarm board", what: "The two most strained parts of the money picture (Fed balance sheet, its bond holdings, lending, fails) against their own record, 0 to 100." },
    spvix: { n: "VIX", need: ["VIXCLS"], get: function (d) { return pairs(d.VIXCLS); }, u: "", d: 1, bad: 1, c: AMBER, guide: [20, 30], every: "daily", src: "Cboe, from FRED (VIXCLS)", what: "The swing in the S&P 500 that options price in for the next 30 days." },
    spstress: { n: "Market stress score", need: ["ab"], get: weekly("ab", function (d) { return ((d.blocks || {}).stress || {}).score; }), u: " of 100", d: 0, bad: 1, c: AMBER, guide: [85], every: "weekly", src: "JustHodl's alarm board", what: "The two most stressed parts of credit, European stress, Italy against Germany and fails, against their own record, 0 to 100." },
    spcri: { n: "Crisis score", need: ["cs"], get: weekly("cs", function (d) { return d.crisis_score; }), u: " of 100", d: 0, bad: 1, c: RED, guide: [80], every: "weekly", src: "JustHodl's crisis scorecard", what: "Your crisis engines in one number, 0 to 100, replayed week by week as each would have read at the time." },
    /* ---- where big money already sits */
    spcta: { n: "Trend funds' S&P 500 position", lite: 1, need: ["dr", "dg.spcta"], get: own("spcta"), bad: -1, u: "%", d: 0, c: CYAN, guide: [0], every: "weekly", src: "JustHodl's systematic flows engine, from prices", what: "How long or short trend followers (CTAs) are in the S&P 500, as a share of the most their rules would hold. Desks watch it for buying or selling still to come. High means they ride a rising trend." },
    spvct: { n: "Volatility control funds' stock share", lite: 1, need: ["dr", "dg.spvct"], get: own("spvct"), bad: 1, u: "%", d: 0, c: CYAN, every: "weekly", src: "JustHodl's systematic flows engine, from prices", what: "How much stock funds that aim for steady swings hold. Low means they have been forced out and must buy back as markets calm; high means they are full." },
    spam: { n: "Fund managers' net S&P 500 futures", lite: 1, need: ["dr", "dg.spam"], get: own("spam"), bad: 1, u: "% of all", d: 1, c: BLUE, every: "weekly", src: "US futures regulator (CFTC) trader reports, through JustHodl's smart money engine", what: "Futures big fund managers hold long less short, as a share of all open contracts, four-week average. Very high means few are left to buy." },
    splev: { n: "Hedge funds' net S&P 500 futures", lite: 1, need: ["dr", "dg.splev"], get: own("splev"), bad: -1, u: "% of all", d: 1, c: AMBER, guide: [0], every: "weekly", src: "US futures regulator (CFTC) trader reports, through JustHodl's smart money engine", what: "The same for leveraged funds. They are nearly always short, often against stocks they own, so its turns say more than its level." },
    spspec: { n: "Speculators' net S&P 500 futures", lite: 1, need: ["dr", "dg.spspec"], get: own("spspec"), bad: 1, u: "% of all", d: 1, c: AMBER, guide: [0], every: "weekly", src: "US futures regulator (CFTC) trader reports, through JustHodl's smart money engine", what: "Large traders with no business to protect, long less short. Read against the crowd: heavily short is said to come before rises." },
    spdix: { n: "Dark pool buying (DIX)", lite: 1, need: ["dr", "dg.spdix"], get: own("spdix"), bad: -1, u: "%", d: 1, c: GREEN, every: "daily", src: "SqueezeMetrics, through JustHodl's dark pool engine, five-day average", what: "Share of off-exchange trading in S&P 500 stocks that looks like buying. High is read as big investors quietly adding." },
    spgex: { n: "Dealers' option hedging (GEX)", lite: 1, need: ["dr", "dg.spgex"], get: own("spgex"), bad: 1, u: "", pre: "$", post: "bn", d: 1, c: CYAN, guide: [0], every: "daily", src: "SqueezeMetrics, through JustHodl's dark pool engine, five-day average", what: "How much option dealers must trade against each 1% move of the S&P 500. High means they calm the market; near or under zero they add to its swings, which is common near lows." },
    spins: { n: "Insiders buying their own stock", lite: 1, need: ["dr", "dg.spins"], get: own("spins"), bad: -1, u: "%", d: 0, c: GREEN, every: "monthly", src: "SEC insider filings, through JustHodl's insider history engine", what: "Of company insiders who traded over three months, the share that bought. Insiders buy most after falls." },
    spmgn: { n: "Money borrowed to buy stocks, on a year", lite: 1, need: ["dr", "dg.spmgn"], get: own("spmgn"), bad: 1, u: "%", d: 0, c: AMBER, hist: 1, guide: [0], every: "monthly, out about four weeks later", src: "FINRA margin debt", what: "Growth of loans that investors took against their stocks. Very fast growth marked the tops of 2000, 2007 and 2021." },
    spcash: { n: "Cash in money funds against stocks", lite: 1, need: ["dr", "dg.spcash"], get: own("spcash"), bad: -1, u: "%", d: 1, c: GREEN, every: "quarterly, out ten weeks later", src: "Federal Reserve Z.1 accounts", what: "Money market funds as a share of the value of all US stocks: the cash on the sidelines. High means much could still be put to work." },
    spalloc: { n: "Share of everyone's money in stocks", lite: 1, need: ["dr", "dg.spalloc"], get: own("spalloc"), bad: 1, u: "%", d: 1, c: AMBER, every: "quarterly, out ten weeks later", src: "Federal Reserve Z.1 accounts", what: "US stocks as a share of all stocks, bonds and loans that investors hold. It speaks about the next ten years, not the next months: readings under 30% were followed by about 12% a year over ten years, readings above 45%, all of them around the year 2000, by a loss." },
    spiss: { n: "New shares less buybacks", lite: 1, need: ["dr", "dg.spiss"], get: own("spiss"), bad: 1, u: "%", d: 2, c: BLUE, hist: 1, guide: [0], every: "quarterly, out ten weeks later", src: "Federal Reserve Z.1 accounts", what: "What companies sold in new stock less what they bought back over a year, as a share of their value. Companies sell stock when it is dear, so high is read as a warning." },
    spbd: { n: "Wall Street dealers' leverage", lite: 1, need: ["dr", "dg.spbd"], get: own("spbd"), bad: 1, u: "x", d: 1, c: AMBER, every: "quarterly, out ten weeks later", src: "Federal Reserve Z.1 accounts", what: "How many dollars of assets brokers and dealers hold for each dollar of their own. High means plenty of risk is already taken." },
    /* ---- central banks, rates and money */
    spcuts: { n: "Central banks cutting less raising", lite: 1, need: ["dr", "dg.spcuts"], get: own("spcuts"), bad: -1, u: "%", d: 0, c: GREEN, hist: 1, guide: [0], every: "monthly", src: "Bank for International Settlements policy rates, through JustHodl's central banks engine", what: "Of about 35 central banks, the share whose rate is lower than six months ago less the share whose rate is higher. Easier money is said to lift stocks later." },
    spfed: { n: "Fed rate against a year ago", lite: 1, need: ["dr", "dg.spfed"], get: own("spfed"), bad: 1, u: " pts", d: 2, c: AMBER, hist: 1, guide: [0], every: "daily", src: "Federal Reserve, from FRED (DFF)", what: "How much the Fed has raised (above zero) or cut (below) in a year: don't fight the Fed." },
    spntfs: { n: "Fed's own recession curve", lite: 1, need: ["dr", "dg.spntfs"], get: own("spntfs"), bad: -1, u: " pts", d: 2, c: CYAN, guide: [0], every: "daily, some days late", src: "Federal Reserve Board's fitted Treasury curve and the 3-month bill", what: "The near-term forward spread Fed economists use: the 3-month rate markets expect in a year and a half less today's. Below zero means markets expect cuts because of trouble." },
    sp10y3m: { n: "10-year less 3-month Treasury yield", lite: 1, need: ["dr", "dg.sp10y3m"], get: own("sp10y3m"), bad: -1, u: " pts", d: 2, c: CYAN, guide: [0], every: "daily", src: "US Treasury, from FRED", what: "The yield curve that called most recessions. Below zero is the warning, though it often comes a year or more early." },
    sp10ch: { n: "10-year yield over six months", lite: 1, need: ["dr", "dg.sp10ch"], get: own("sp10ch"), bad: 1, u: " pts", d: 2, c: AMBER, hist: 1, guide: [0], every: "daily", src: "US Treasury, from FRED", what: "How far the 10-year Treasury yield rose or fell in half a year. Fast rises press on stock prices." },
    sptp: { n: "Extra pay for holding long bonds", lite: 1, need: ["dr", "dg.sptp"], get: own("sptp"), bad: -1, u: "%", d: 2, c: BLUE, guide: [0], every: "daily, a week late", src: "Federal Reserve Board model, from FRED (THREEFYTP10)", what: "The 10-year term premium: what investors ask for the risk of holding a 10-year bond instead of rolling short ones." },
    spm2: { n: "Money supply growth after inflation", lite: 1, need: ["dr", "dg.spm2"], get: own("spm2"), bad: -1, u: "%", d: 1, c: GREEN, guide: [0], every: "monthly", src: "Federal Reserve and US Labor Department, as first published", what: "How fast US money (M2) grows on a year, less consumer price inflation. More money than prices need tends to find its way into markets." },
    /* ---- the economy ahead */
    spads: { n: "US economy day by day (ADS)", lite: 1, need: ["dr", "dg.spads"], get: own("spads"), bad: -1, u: "", d: 2, c: CYAN, guide: [0], every: "about weekly", src: "Philadelphia Fed ADS business conditions index", what: "Jobs, output, income and sales in one daily number. Zero is average growth." },
    spcfn: { n: "US activity, 85 measures (CFNAI)", lite: 1, need: ["dr", "dg.spcfn"], get: own("spcfn"), bad: -1, u: "", d: 2, c: CYAN, guide: [0, -0.7], every: "monthly", src: "Chicago Fed national activity index, three-month average, as first published", what: "Zero is average growth; under -0.70 a recession has usually begun." },
    spclaim: { n: "New jobless claims on a year", lite: 1, need: ["dr", "dg.spclaim"], get: own("spclaim"), bad: 1, u: "%", d: 0, c: AMBER, guide: [0], every: "weekly", src: "US Labor Department, from FRED (ICSA), four-week average", what: "Growth of people newly out of work. A steady rise was an early sign of most recessions." },
    spjob: { n: "Jobless rate off its low (Sahm)", lite: 1, need: ["dr", "dg.spjob"], get: own("spjob"), bad: 1, u: " pts", d: 2, c: AMBER, guide: [0.5], every: "monthly", src: "US Labor Department, as first published", what: "The jobless rate's three-month average less its lowest of the year before. Past 0.50 a recession has nearly always been under way." },
    spperm: { n: "Building permits on a year", lite: 1, need: ["dr", "dg.spperm"], get: own("spperm"), bad: -1, u: "%", d: 0, c: GREEN, hist: 1, guide: [0], every: "monthly", src: "US Census Bureau, as first published", what: "New homes that got a permit, against a year before. Housing turns before the rest of the economy." },
    spphil: { n: "New factory orders (Philadelphia Fed)", lite: 1, need: ["dr", "dg.spphil"], get: own("spphil"), bad: -1, u: "", d: 0, c: GREEN, hist: 1, guide: [0], every: "monthly", src: "Philadelphia Fed manufacturing survey, three-month average", what: "Firms with more new orders less firms with fewer: a free stand-in for the ISM new orders index." },
    spsurp: { n: "US data against forecasts", lite: 1, need: ["dr", "dg.spsurp"], get: own("spsurp"), bad: -1, u: "", d: 0, c: CYAN, hist: 1, guide: [0], every: "daily", src: "JustHodl's economic surprise index", what: "Above zero, US figures come in better than economists expected." },
    spmich: { n: "Consumer mood (Michigan)", lite: 1, need: ["dr", "dg.spmich"], get: own("spmich"), bad: 1, u: "", d: 0, c: BLUE, every: "monthly", src: "University of Michigan consumer sentiment, from FRED", what: "Read against the crowd: the gloomiest months were often good times to own stocks." },
    spnews: { n: "Mood of economic news", lite: 1, need: ["dr", "dg.spnews"], get: own("spnews"), bad: -1, u: "", d: 2, c: CYAN, guide: [0], every: "weekly", src: "San Francisco Fed daily news sentiment index", what: "How upbeat US newspapers write about the economy. Zero is neutral." },
    spepu: { n: "Policy uncertainty in the news", lite: 1, need: ["dr", "dg.spepu"], get: own("spepu"), bad: -1, u: "", d: 0, c: AMBER, every: "daily", src: "Baker, Bloom and Davis, from FRED (USEPUINDXD), 30-day average", what: "How often newspapers write about uncertain economic policy. Investors ask a better price when it is high, so high is read as hopeful." },
    spoil: { n: "Oil price on a year", lite: 1, need: ["dr", "dg.spoil"], get: own("spoil"), bad: 1, u: "%", d: 0, c: AMBER, guide: [0], every: "daily, some days late", src: "US Energy Department (WTI), from FRED", what: "How much dearer oil is than a year ago. Sharp rises act like a tax on spending and profits." },
    spcycle: { n: "Late-cycle risk mix", lite: 1, need: ["dr", "dg.spcycle"], get: own("spcycle"), bad: 1, u: " of 100", d: 0, c: AMBER, guide: [70], every: "monthly", src: "JustHodl, from Shiller's file, the Treasury, the Philadelphia Fed and the US Labor Department", what: "A bear market gauge of the kind big banks publish: stock prices to earnings, a flat yield curve, strong factories, low joblessness and core inflation, each as its place in its own past, averaged." },
    /* ---- credit, from the banks' and bond buyers' side */
    spebp: { n: "Bond buyers' nerves (excess bond premium)", lite: 1, need: ["dr", "dg.spebp"], get: own("spebp"), bad: 1, u: " pts", d: 2, c: AMBER, guide: [0], every: "monthly", src: "Federal Reserve Board (Gilchrist and Zakrajsek)", what: "The part of company bond spreads that default risk does not explain. Above zero, lenders are pulling back." },
    spsloos: { n: "Banks tightening their loans", lite: 1, need: ["dr", "dg.spsloos"], get: own("spsloos"), bad: 1, u: "%", d: 0, c: AMBER, hist: 1, guide: [0], every: "quarterly", src: "Federal Reserve loan officer survey, from FRED (DRTSCILM)", what: "Share of banks making it harder for larger companies to borrow, less those making it easier." },
    spbaa: { n: "Company bond spread over three months", lite: 1, need: ["dr", "dg.spbaa"], get: own("spbaa"), bad: 1, u: " pts", d: 2, c: AMBER, hist: 1, guide: [0], every: "daily", src: "Moody's Baa yield less the 10-year Treasury, from FRED (BAA10Y)", what: "Change in the extra yield that solid-to-middling companies pay. Widening is an early warning." },
    /* ---- what other markets say */
    spsemi: { n: "Chip stocks against the S&P 500", lite: 1, need: ["dr", "dg.spsemi"], get: own("spsemi"), bad: -1, u: "%", d: 0, c: GREEN, guide: [0], every: "daily", src: "PHLX Semiconductor index and S&P 500 closes", what: "How much chip stocks beat (above zero) or trailed the S&P 500 over six months. Chips feel a slowdown first." },
    spcyc: { n: "Shopping against everyday goods", lite: 1, need: ["dr", "dg.spcyc"], get: own("spcyc"), bad: -1, u: "%", d: 0, c: GREEN, guide: [0], every: "daily", src: "Closes of the XLY and XLP funds", what: "Consumer discretionary stocks against staples over six months. Investors hide in everyday goods when they turn careful." },
    spdol: { n: "Dollar over six months", lite: 1, need: ["dr", "dg.spdol"], get: own("spdol"), bad: 1, u: "%", d: 1, c: AMBER, hist: 1, guide: [0], every: "daily", src: "ICE US Dollar Index closes", what: "How much the dollar gained or lost in half a year. A rising dollar tightens money around the world and cuts foreign profits." },
    spcuau: { n: "Copper against gold", lite: 1, need: ["dr", "dg.spcuau"], get: own("spcuau"), bad: -1, u: "%", d: 0, c: AMBER, guide: [0], every: "daily", src: "Futures closes", what: "Copper follows growth, gold follows fear. Six-month change of one against the other." },
    spgp: { n: "Gold against platinum", lite: 1, need: ["dr", "dg.spgp"], get: own("spgp"), bad: -1, u: "x", d: 2, c: AMBER, every: "daily", src: "Futures closes", what: "Ounces of platinum one ounce of gold buys. Gold dear against platinum means investors fear big risks, and stocks are then said to be priced to do well." },
    sptran: { n: "Transports against industrials", lite: 1, need: ["dr", "dg.sptran"], get: own("sptran"), bad: -1, u: "%", d: 0, c: BLUE, guide: [0], every: "daily", src: "Dow Jones averages", what: "Dow theory's check: goods that are made must also be moved. Six-month change of one against the other." },
    spsml: { n: "Small companies against the S&P 500", lite: 1, need: ["dr", "dg.spsml"], get: own("spsml"), bad: -1, u: "%", d: 0, c: BLUE, guide: [0], every: "daily", src: "Russell 2000 and S&P 500 closes", what: "Small companies lean on the home economy and on loans, so they are watched for early turns." },
    spajy: { n: "Australian dollar in yen", lite: 1, need: ["dr", "dg.spajy"], get: own("spajy"), bad: -1, u: "%", d: 0, c: CYAN, guide: [0], every: "daily", src: "Currency closes", what: "The currency pair traders watch for appetite for risk, over six months. The yen rises when they take money home." },
    spworld: { n: "World markets in an uptrend", lite: 1, need: ["dr", "dg.spworld"], get: own("spworld"), bad: -1, u: "%", d: 0, c: GREEN, guide: [50], every: "daily", src: "JustHodl's world indices engine", what: "Share of stock markets outside the US that stand above their own 40-week average." },
    /* ---- trend and calendar */
    spmom: { n: "S&P 500 momentum, 12 months less the last", lite: 1, need: ["dr", "dg.spmom"], get: own("spmom"), bad: -1, u: "%", d: 0, c: GREEN, hist: 1, guide: [0], every: "daily", src: "S&P 500 daily closes", what: "The trend signal quant funds follow: the gain from a year ago to a month ago." },
    spcop: { n: "Coppock curve", lite: 1, need: ["dr", "dg.spcop"], get: own("spcop"), bad: -1, u: "", d: 0, c: GREEN, hist: 1, guide: [0], every: "monthly", src: "S&P 500 month-end closes", what: "A slow momentum line made to find major lows: the classic buy is a turn up from below zero." },
    spthr: { n: "Breadth thrust: stocks above their 20-day average", lite: 1, need: ["dr", "dg.spthr"], get: own("spthr"), bad: -1, u: "%", d: 0, c: GREEN, guide: [90], every: "daily", src: "JustHodl's count over the members of each day, from your Sharadar price history", what: "A jump from few stocks to 90% or more marks buying everywhere at once. The highest day of the last three months is what is weighed." },
    spsea: { n: "Season and election cycle", lite: 1, need: ["dr", "dg.spsea"], get: own("spsea"), bad: -1, u: "%", d: 1, c: BLUE, hist: 1, guide: [0], every: "monthly", src: "S&P 500 closes since 1927", what: "What the next six months did on average from this month of the year and this half of the president's term, from earlier years only." },
    /* ---- swings */
    spvvix: { n: "Swings of the VIX itself (VVIX)", lite: 1, need: ["dr", "dg.spvvix"], get: own("spvvix"), bad: 1, u: "", d: 0, c: AMBER, every: "daily", src: "Cboe, five-day average", what: "What options on the VIX cost: how nervous investors are about sudden fear." },
    spmove: { n: "Swings in Treasury bonds (MOVE)", lite: 1, need: ["dr", "dg.spmove"], get: own("spmove"), bad: 1, u: "", d: 0, c: AMBER, every: "daily", src: "ICE BofA MOVE index, five-day average", what: "The VIX of the bond market. Trouble in bonds often reaches stocks." }
  };
  /* the windows the chart already had; the ones with a reading here only show it in the list */
  var HAD = {
    xeps: { n: "Earnings breadth and growth", need: ["eg"], get: monthly("net"), u: " pts", d: 0, bad: -1, rec: 1, every: "monthly", src: EGS, what: "Share of S&P 500 companies with growing earnings minus the share with falling ones, with the index's own earnings growth as a line." },
    xbnhl: { n: "New highs minus new lows", need: ["br"], get: spread("nh", "nl"), u: "", d: 0, bad: -1 },
    xbadl: { n: "Advance-decline line" }, xbmco: { n: "McClellan oscillator" }, xcred: { n: "CCC credit spread trend" }, xliq: { n: "Fed net liquidity" }, xvts: { n: "VIX against 3-month VIX" }, xskew: { n: "SKEW: priced crash risk" },
    xfrag: { n: "Fragility: absorption, turbulence" }, xrai: { n: "Risk appetite" }, xvrp: { n: "Volatility risk premium", lite: 1, need: ["dr", "dg.xvrp"], get: own("xvrp"), u: "", d: 0, bad: -1, every: "daily", src: "JustHodl's quant tools engine, VIX and S&P 500 closes", what: "The VIX squared less the swings a model expects over the next month, in variance points: how much more investors pay for S&P 500 insurance than it should cost. High means fear is overpriced, which paid well over the next month." }, xrgm: { n: "Market regime, every engine" }
  };
  var GROUPS = [
    ["Company profits", ["xeps", "spni", "speps", "sprvt", "spbeat", "sprev", "spsec", "sprec", "sploss", "sptop", "spnm", "spom", "spgm", "spmar", "sproe", "spfcf", "spbb", "spcapx", "spnd", "spic"]],
    ["Valuation ratios", ["spcape", "sppe", "spmed", "spps", "sppb", "spev", "sppf", "sperp", "spdy", "spby", "spbuf", "spq"]],
    ["Where big money sits", ["spcta", "spvct", "spam", "splev", "spspec", "spdix", "spgex", "spins", "spmgn", "spcash", "spalloc", "spiss", "spbd"]],
    ["Central banks, rates and money", ["spcuts", "spfed", "spntfs", "sp10y3m", "sp10ch", "sptp", "spm2"]],
    ["The economy ahead", ["spoil", "spads", "spcfn", "spclaim", "spjob", "spperm", "spphil", "spsurp", "spmich", "spnews", "spepu", "spcycle"]],
    ["What other markets say", ["spsemi", "spdol", "spgp", "spcyc", "spcuau", "sptran", "spsml", "spajy", "spworld"]],
    ["How many stocks", ["spab", "spab5", "spath", "spatl", "spnear", "spbear", "spfall", "spup", "spgc", "xbnhl", "xbadl", "xbmco", "spus", "spush"]],
    ["Price, trend and season", ["spdd", "sp200", "speqw", "spmom", "spcop", "spthr", "spsea"]],
    ["Credit and financial conditions", ["spccc", "sphy", "spebp", "spsloos", "spbaa", "spfci", "spfsi", "xcred"]],
    ["US Treasury fails", ["spfail"]],
    ["Plumbing", ["spplm", "sprepo", "spbill", "spcurve", "spres", "spliqs", "xliq"]],
    ["Risk", ["spcri", "spstress", "spvix", "xvrp", "xvts", "xskew", "spvvix", "spmove", "xfrag", "xrai", "xrgm"]]
  ];
  /* the ones that held up best on past moves stand first, as the last monthly test left them; the rest stay in their own group */
  var BEST = "Best tested for direction";
  function groups() {
    var b = ((DOC.dr || {}).best || []).filter(def); if (!b.length) return GROUPS;
    return [[BEST, b]].concat(GROUPS.map(function (g) { return [g[0], g[1].filter(function (id) { return b.indexOf(id) < 0; })]; }));
  }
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
    if (f.trend) {                                    // a total that grows with the economy: its growth on a year is what is weighed
      var all = o.v.map(function (x, i) { return f.sum ? x + o.w[i] : x; });
      o.g = o.t.map(function (t, i) { var b = yearBack(t), j = at(o.t, b); return j >= 0 && o.t[j] >= b - 45 * DAY && all[j] > 0 ? (all[i] / all[j] - 1) * 100 : NaN; });
      var h = pairs(o.t.map(function (t, i) { return [t, o.g[i]]; })), pl = places(h, f.bad), at1 = {}; h.t.forEach(function (t, i) { at1[t] = pl[i]; });
      o.p = o.t.map(function (t) { return at1[t] === undefined ? NaN : at1[t]; });
    } else o.p = places(o, f.bad);
    var L = o.t.length - 1, y = at(o.t, yearBack(o.t[L]));
    o.last = o.t[L]; o.first = o.t[0]; o.now = o.v[L]; o.now2 = o.w ? o.w[L] : NaN; o.place = o.p[L]; o.grow = o.g ? o.g[L] : NaN; o.n = o.c && f.cnt ? o.c[L] : NaN;
    if (y >= 0 && o.t[y] >= yearBack(o.last) - 45 * DAY) { o.ago = o.v[y]; o.ago2 = o.w ? o.w[y] : NaN; o.nago = num(o.n) ? o.c[y] : NaN; }
    return DATA[id] = o;
  }
  /* today's reading from the daily summary, for the list; the window and the i read the whole history */
  function glance(id) {
    var g = DOC.dr && (DOC.dr.gauges || {})[id]; if (!g || !def(id) || !def(id).lite) return null;
    return { t: [g.t * DAY], v: [g.v], last: g.t * DAY, first: g.f * DAY, now: g.v, ago: num(g.a) ? g.a : undefined, now2: NaN, n: NaN, grow: NaN, place: 100 - g.h };
  }
  function look(id) { return data(id) || glance(id); }
  function need(id) { return Promise.all((def(id).need || []).map(load)).then(function () { return data(id); }); }
  function fmt(f, v, sign) {
    if (!num(v)) return "–";
    var s = Math.abs(v).toLocaleString("en-US", { minimumFractionDigits: f.d, maximumFractionDigits: f.d }), z = Number(Math.abs(v).toFixed(f.d)) === 0;
    return (z ? "" : v < 0 ? "−" : sign ? "+" : "") + (f.pre || "") + s + (f.post || "") + (sign ? (f.u === "%" ? " pts" : f.u === " of 100" || f.u === " of 11" ? "" : f.u) : f.u);
  }
  function hot(o, f) { return !!o && !f.calm && num(o.place) && o.place >= 80; }      // calm: a slow drift, so its place in history is no stress
  function cool(o, f) { return !!o && !!f.lite && num(o.place) && o.place <= 20; }
  function lean(o, f) { return !f.lite || !num(o.place) ? "" : o.place >= 80 ? "on its cautious side" : o.place <= 20 ? "on its hopeful side" : "in its middle"; }
  /* of 100 pairs of days, how many it put in the right order: [to 2010, since 2011, luck, luck, after its strongest fifth since 2011, usual, separate times, verdict] */
  var ASKS = [["1m", "1 month"], ["3m", "3 months"], ["6m", "6 months"], ["12m", "12 months"]];
  var DIR = { edge: "held up in both periods, beyond luck", held: "held up in both periods, luck not ruled out", leaned: "leaned the right way in both periods, luck not ruled out", rule: "beat holding in both periods, luck not ruled out", hint: "leaned right on one question, luck not ruled out", none: "did not call direction", short: "too short to judge" };
  function score(id) { return (DOC.dr && (DOC.dr.score || {})[id]) || null; }
  function pts(z) { return z.slice(0, 2).map(function (x) { return num(x) ? Math.round(x) : "–"; }).join(" / "); }
  function scored(id) { var s = score(id); return s ? "6 months " + pts(s.q["6m"]) + ", falls " + pts(s.q.fall) : ""; }
  function where(o, f) {
    if (!num(o.place)) return "";
    var y = new Date(o.first * 1000).getUTCFullYear(), side = o.place >= 50, p = Math.min(99, Math.round(side ? o.place : 100 - o.place));
    if (f.trend) return "growth " + (side === f.bad > 0 ? "higher than " : "lower than ") + p + "% of its readings since " + y;
    return (side === f.bad > 0 ? "higher than " : "lower than ") + p + "% of its readings since " + y;
  }
  function reads(id) {
    var f = def(id), o = look(id); if (!o) return "";
    if (pair(f)) return f.two[0].toLowerCase() + " " + fmt(f, o.now) + ", " + f.two[1].toLowerCase() + " " + fmt(f, o.now2);
    return num(o.n) ? many(o.n) + " (" + fmt(f, o.now) + ")" : fmt(f, o.now);
  }
  function pair(f) { return !!(f.two && f.two[0] !== "Conditions"); }                       // two lines that both matter
  function before(f, o) { return pair(f) ? fmt(f, o.ago) + " and " + fmt(f, o.ago2) : num(o.nago) ? o.nago.toLocaleString("en-US") + " (" + fmt(f, o.ago) + ")" : fmt(f, o.ago); }
  function brief(f, o) { return pair(f) ? fmt(f, o.now) + " / " + fmt(f, o.now2) : num(o.n) && f.d ? many(o.n) : fmt(f, o.now); }
  function many(n) { return n.toLocaleString("en-US") + (n === 1 ? " stock" : " stocks"); }
  /* the change from a year ago as the list and the phone show it: growth for a total, both lines together where they add up */
  function change(f, o) {
    if (f.trend) return num(o.grow) ? (o.grow < 0 ? "−" : "+") + Math.abs(o.grow).toFixed(1) + "%" : "";
    if (!num(o.ago)) return "";
    if (num(o.nago) && f.d) return (o.n < o.nago ? "−" : o.n > o.nago ? "+" : "") + Math.abs(o.n - o.nago);
    return fmt(f, o.now - o.ago + (f.add ? o.now2 - o.ago2 : 0), true);
  }
  var SAY = { none: "no warning edge", held: "slight warning, may be luck", hint: "slight warning, may be luck", short: "too short to judge" };
  var HELD = "It leaned the right way in both periods, but only a little, and with some sixty questions asked one like it turns up by luck.";
  function record(id) {
    var r = RECORD[id]; if (!r) return "";
    var one = function (z, name) { return !z ? "" : name + ": " + (num(z[0]) ? z[0].toFixed(0) + "% of the time, usual " + z[1].toFixed(0) + "%" : "it never stood there long enough to count") + ". "; };
    return "After its most stressed fifth of readings the S&P 500 fell 10% or more within six months. " + one(r.e, (r.e ? r.e[3] : "") + " to 2010") + one(r.l, (r.l ? r.l[3] : "") + " on") +
      (r.v === "short" ? "One stretch only, too short to judge." : r.v === "held" || r.v === "hint" ? HELD : "It did not hold up in both periods, so it shows stress but does not call falls on its own.");
  }
  function told(id) {                               // the record in words, for the hover and the i
    var s = score(id), z, d = DOC.dr; if (!s) return "";
    z = s.q["6m"];
    return "In the right order, of 100 pairs of days (1996 to 2010 / since 2011, 50 is a coin): " + ASKS.map(function (k) { return k[1] + " ahead " + pts(s.q[k[0]]); }).join(", ") + ", falls of 10% " + pts(s.q.fall) + ". It " + DIR[s.v].replace("too short", "is too short") + "." +
      (num(z[4]) && num(z[5]) ? " Since 2011, after its most hopeful fifth of readings the S&P 500 moved " + sgn(z[4]) + "% on average over six months, usual " + sgn(z[5]) + "%." : "") + (d.gauges && d.gauges[id] && d.gauges[id].r ? " Its publisher redraws the past, so the score may flatter it." : "");
  }
  function sgn(x) { return (x < 0 ? "−" : "+") + Math.abs(x).toFixed(1); }
  function tip(id) {
    var f = def(id), o = look(id), a = [f.n, f.what];
    if (o) a.push("Now " + reads(id) + (num(o.ago) ? ", a year ago " + before(f, o) : "") + (num(o.grow) ? " (" + change(f, o) + ")" : "") + (where(o, f) ? ", " + where(o, f) : "") + ". " + say(o.last) + ".");
    if (score(id)) a.push(told(id));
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
    if (!DOC.dr && !WAIT.dr && !FAIL.dr) load("dr").catch(function () {});       // the record of every gauge, for the hover and the i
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
    /* the names of two lines stand above the plot, so they cover neither line (1.7.0 of jh-chart-indyoy.js and later) */
    var Y = W && W.JHIndYoY, named = false; try { named = !!(f.two && two.length && Y && Y.info && Y.info(c, "names", [[f.two[0], f.c], [f.two[1], f.c2]])); } catch (e) {}
    if (two.length) { var s2 = c.addLineSeries({ color: f.c2, lineWidth: pair(f) ? 2 : 1, lastValueVisible: true, priceLineVisible: false, title: named ? "" : f.two[1], priceFormat: fm }); s2.jhTurnSkip = true; s2.setData(two); ctx.out.push(s2); }
    var opt = { color: f.c, lineWidth: 2, lastValueVisible: true, priceLineVisible: false, title: f.two && !named ? f.two[0] : "", priceFormat: fm };
    var L = f.hist ? c.addHistogramSeries(Object.assign({ base: 0 }, opt)) : c.addLineSeries(Object.assign({ crosshairMarkerVisible: true, crosshairMarkerRadius: 3 }, opt));
    L.setData(f.two ? main.map(function (p) { return { time: p.time, value: p.value }; }) : main); ctx.out.push(L);
    var ch = change(f, o), r = RECORD[id];
    head(ctx, id, reads(id) + (num(o.ago) ? ", a year ago " + before(f, o) + (f.trend && ch ? " (" + ch + ")" : "") : "") + (where(o, f) ? " · " + where(o, f).replace(" its readings", "").replace("% of since", "% since") : "") + (f.lite ? (score(id) ? " · right order " + scored(id) + " of 100, " + DIR[score(id).v] : "") : r ? " · " + SAY[r.v] : "") + " · " + say(o.last),
      brief(f, o) + (ch ? " · " + ch + " y/y" : ""));
    return main;
  }

  /* ---------------------------------------------------------------- the drop box */
  var menu = null, btn = null;
  function css() {
    if (!D || D.getElementById("jhsp-css")) return;
    var s = D.createElement("style"); s.id = "jhsp-css";
    s.textContent = "#tfbar #btn-spx{color:var(--fg,#d1d4dc);border-color:" + CYAN + "}" +
      ".jhsp-i{margin-left:6px;width:18px;height:18px;border-radius:50%;border:1px solid " + AMBER + ";background:none;color:" + AMBER + ";font:italic 12px Georgia,serif;line-height:1;cursor:pointer;padding:0;pointer-events:auto;vertical-align:middle;flex:none}" +
      "#jhsp-menu{position:fixed;z-index:100000;display:none;box-sizing:border-box;width:min(440px,calc(100vw - 16px));max-height:76vh;overflow:hidden;background:var(--bg2,#1e222d);border:1px solid var(--line,#2a2e39);border-radius:6px;box-shadow:0 8px 24px rgba(0,0,0,.4);padding:4px 0 6px;font:13px -apple-system,Segoe UI,Roboto,sans-serif;color:var(--fg,#d1d4dc)}" +
      "#jhsp-menu.on{display:flex;flex-direction:column}#jhsp-menu .body{overflow:auto;min-height:0}#jhsp-menu .find{padding:4px 10px 6px}#jhsp-menu .find input{width:100%;box-sizing:border-box;height:30px;padding:0 8px;border:1px solid var(--line,#2a2e39);border-radius:4px;background:transparent;color:inherit;font:inherit}#jhsp-menu .shut{display:none}#jhsp-menu .lab{display:flex;width:100%;align-items:baseline;gap:8px;background:none;border:0;border-top:1px solid var(--line,#2a2e39);padding:9px 44px 7px 12px;color:inherit;font:inherit;text-align:left;cursor:pointer}#jhsp-menu .lab:hover{background:var(--hover,#2a2e39)}#jhsp-menu .gn{font-weight:600}#jhsp-menu .gi,#jhsp-menu .gy{color:" + GREY + ";font-size:12px}#jhsp-menu .gi b{color:" + RED + ";font-weight:400}#jhsp-menu .gi i{color:" + GREEN + ";font-style:normal}#jhsp-menu .gy{margin-left:auto}" +
      "#jhsp-menu .row{display:flex;align-items:center}#jhsp-menu .row button.go{flex:1;min-width:0;display:grid;grid-template-columns:minmax(0,1fr) auto 74px;gap:8px;align-items:center;text-align:left;background:none;border:0;color:inherit;padding:6px 0 6px 12px;cursor:pointer;font:inherit;line-height:1.25}" +
      "#jhsp-menu .row button.go:hover{background:var(--hover,#2a2e39)}#jhsp-menu .row button.go.on .nm{color:" + CYAN + "}#jhsp-menu .v,#jhsp-menu .y{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}#jhsp-menu .y,#jhsp-menu .op{color:" + GREY + ";font-size:12px}#jhsp-menu .v.hot{color:" + RED + ";font-weight:600}" +
      "#jhsp-menu .v.cool{color:" + GREEN + ";font-weight:600}#jhsp-menu .sc{display:block;color:" + GREY + ";font-size:11px;margin-top:1px}" +
      "#jhsp-menu .nfo{background:none;border:0;color:" + AMBER + ";cursor:pointer;width:36px;padding:6px 0;font:italic 14px Georgia,serif}#jhsp-menu .foot{padding:8px 12px 4px;color:" + GREY + ";font-size:11.5px;line-height:1.45;border-top:1px solid var(--line,#2a2e39);margin-top:6px}" +
      "#jhsp-menu .row .jhkt+button.go{padding-left:6px}#jhsp-menu .nm .jhkt-m{-webkit-box-decoration-break:clone;box-decoration-break:clone;line-height:1.6}#jhsp-menu .lab.tl{border-top:0;cursor:default}#jhsp-menu .lab.tl:hover{background:none}#jhsp-menu .jhkt-top+.lab{border-top:0}" +
      "@media(max-width:480px){#jhsp-menu .row button.go{grid-template-columns:minmax(0,1fr) fit-content(86px) 58px}#jhsp-menu .v{white-space:normal}#jhsp-menu .nfo{width:30px}}" +
      "#jhsp-menu .trow button.go{width:100%;display:grid;grid-template-columns:minmax(0,1fr) auto 62px;gap:8px;align-items:center;text-align:left;background:none;border:0;color:inherit;padding:6px 12px;cursor:pointer;font:inherit;line-height:1.25}#jhsp-menu .trow button.go:hover{background:var(--hover,#2a2e39)}#jhsp-menu .trow button.go.on .nm{color:" + CYAN + "}#jhsp-menu .turns{border-bottom:1px solid var(--line,#2a2e39)}#jhsp-menu .turns .lab{padding-right:12px;border-top:0}#jhsp-menu .turns .foot{border-top:0;margin-top:0}#jhsp-menu .more{background:none;border:0;color:" + CYAN + ";font:inherit;font-size:12px;padding:4px 12px;cursor:pointer}" +
      "#jhsp-menu .off{background:none;border:1px solid var(--line,#2a2e39);border-radius:4px;color:inherit;font:inherit;font-size:12px;padding:4px 10px;cursor:pointer;margin:6px 0 2px 12px}" +
      "#jhsp-card{position:fixed;z-index:100001;right:16px;top:64px;width:min(400px,calc(100vw - 16px));max-height:calc(100vh - 90px);overflow:auto;box-sizing:border-box;background:var(--bg2,#1e222d);color:var(--fg,#d1d4dc);border:1px solid var(--line,#2a2e39);border-radius:8px;box-shadow:0 10px 30px rgba(0,0,0,.45);padding:14px 16px;font:13px/1.5 -apple-system,Segoe UI,Roboto,sans-serif}" +
      "#jhsp-card .t{display:flex;justify-content:space-between;align-items:center;font-size:15px;font-weight:600}#jhsp-card .x{background:none;border:0;color:inherit;font-size:22px;line-height:1;cursor:pointer;padding:2px 8px}#jhsp-card .big{font-size:24px;font-weight:600;margin:4px 0 0}#jhsp-card .big.hot{color:" + RED + "}#jhsp-card .big.cool{color:" + GREEN + "}#jhsp-card p{margin:6px 0}#jhsp-card .q{color:" + GREY + "}" +
      "#jhsp-card table{width:100%;border-collapse:collapse;margin:8px 0;font-variant-numeric:tabular-nums}#jhsp-card th{font-weight:500;color:" + GREY + ";text-align:right;font-size:11.5px;padding:3px 0}#jhsp-card td{text-align:right;padding:4px 0;border-top:1px solid var(--line,#2a2e39)}#jhsp-card th+th,#jhsp-card td+td{padding-left:12px;white-space:nowrap}#jhsp-card th:first-child,#jhsp-card td:first-child{text-align:left}@media(max-width:640px){#jhsp-card{right:8px;left:8px;width:auto;top:56px}}";
    (D.head || D.documentElement).appendChild(s);
  }
  function isOn(id) { try { return !!(W.jhIndicatorOn && W.jhIndicatorOn(id)); } catch (e) { return false; } }
  /* the color tags of the Khalid menu (jh-chart-khalid-tags.js), the same ones here; red ahead of the others: Khalid, Dec 31 2026 00:33 UTC */
  var HEARD = false;
  function tags() { var T = W && W.JHKhalidTags; if (T && !HEARD && T.on) { HEARD = true; T.on(paint); } return T || null; }
  function rowHtml(id, top) {
    var T = tags(), f = def(id), o = look(id), on = isOn(id), bad = (f.lite ? ["dr"] : f.need || []).some(function (k) { return FAIL[k]; });
    var v = o ? brief(f, o) : f.need ? (bad ? "not read" : "…") : "<span class=op>open</span>";
    return "<div class=row data-row='" + id + "'>" + (T ? T.button(id, f.n) : "") + "<button type=button class='go" + (on ? " on" : "") + "' data-id='" + id + "' aria-pressed=" + on + (f.what || o ? " title='" + esc(tip(id)) + "'" : "") + "><span class=nm>" + (top === true && T ? "<span" + T.mark(id) + ">" : "") + (on ? "✓ " : "") + esc(f.n) + (top === true && T ? "</span>" : "") + (score(id) ? "<span class=sc>" + scored(id) + "</span>" : "") + "</span><span class='v" + (hot(o, f) ? " hot" : cool(o, f) ? " cool" : "") + "'>" + v + "</span><span class=y>" +
      (o ? change(f, o).replace(" pts", "") : "") + "</span></button>" + (f.what ? "<button type=button class=nfo data-nfo='" + id + "' aria-label='What is " + esc(f.n) + "'>i</button>" : "<span class=nfo></span>") + "</div>" + (T ? T.strip(id, f.n) : "");
  }
  var OPEN = null, FIND = "", KEEP = "jh-spx-open";
  function opened() { if (!OPEN) { try { OPEN = JSON.parse(W.localStorage.getItem(KEEP) || "null"); } catch (e) {} if (!Array.isArray(OPEN)) OPEN = []; } return OPEN; }
  function flip(name) { var o = opened(), i = o.indexOf(name); if (i >= 0) o.splice(i, 1); else o.push(name); try { W.localStorage.setItem(KEEP, JSON.stringify(o)); } catch (e) {} }
  function menuHtml() {
    var ALL = groups(), some = ALL.some(function (g) { return g[1].some(isOn); }), q = FIND.trim().toLowerCase(), any = 0, T = tags(), home = {}, up = {}, top = "";
    var fits = function (id, g) { return !q || (def(id).n + " " + g + " " + (def(id).what || "")).toLowerCase().indexOf(q) >= 0; };
    if (T) {
      T.css(); ALL.forEach(function (g) { g[1].forEach(function (id) { home[id] = g[0]; }); });
      T.list().forEach(function (x) { if (!home[x.id]) return; up[x.id] = 1; if (fits(x.id, home[x.id])) { top += rowHtml(x.id, true); any++; } });
      if (top) top = "<div class=jhkt-top><div class='lab tl'><span class=gn>Your color tags</span><span class=gy>vs a year ago</span></div>" + top + "</div>";
    }
    var body = ALL.map(function (g) {
      var all = g[1].filter(function (id) { return !up[id]; }), ids = all.filter(function (id) { return fits(id, g[0]); }); if (!ids.length) return ""; any++;
      var on = all.filter(isOn).length, red = all.filter(function (id) { return hot(look(id), def(id)); }).length, green = all.filter(function (id) { return cool(look(id), def(id)); }).length, sh = !!q || opened().indexOf(g[0]) >= 0;
      return "<button type=button class='lab' data-group='" + esc(g[0]) + "' aria-expanded=" + sh + "><span class=gn>" + (sh ? "▾ " : "▸ ") + esc(g[0]) + "</span><span class=gi>" + all.length + (on ? ", " + on + " on" : "") + (red ? ", <b>" + red + " in red</b>" : "") + (green ? ", <i>" + green + " in green</i>" : "") + "</span><span class=gy>" + (sh ? "vs a year ago" : "") + "</span></button><div class='grp" + (sh ? "" : " shut") + "'>" + ids.map(function (id) { return rowHtml(id); }).join("") + "</div>";
    }).join("");
    return top + turnHtml(q) + body + (any ? "" : "<div class=foot>Nothing here goes by that name.</div>") + (some ? "<button type=button class=off>Turn these off</button>" : "") +
      "<div class=foot>" + foot() + "</div>";
  }
  /* the indicators whose year change turned in the last three Fridays, his red tagged ones first, then the newest; red = turning the bad way for stocks or credit, green = the good way */
  var NEW = 2, MOST = 8, ALLTURNS = false, IT = function () { return W && W.JHIndTurn; };
  function turning() {
    var r = (DOC.tn || {}).rows || {}, last = (DOC.tn || {}).week || 0;
    return Object.keys(r).filter(function (id) { return def(id) && r[id].k !== "none" && last - r[id].w <= NEW; }).sort(function (a, b) { var T = tags(), t = T && T.get ? (T.get(b) === "red") - (T.get(a) === "red") : 0; return t || r[b].w - r[a].w || (r[a].k === "likely" ? 0 : 1) - (r[b].k === "likely" ? 0 : 1); });
  }
  function turnHtml(q) {
    var ids = turning(), r = (DOC.tn || {}).rows || {}, bad, all = q ? [] : ids; if (!all.length) return "";
    bad = all.filter(function (id) { return r[id].d === def(id).bad; }).length;
    var sh = opened().indexOf("-turns") < 0, some = ALLTURNS ? all : all.slice(0, MOST);
    return "<div class=turns><button type=button class=lab data-group='-turns' aria-expanded=" + sh + "><span class=gn>" + (sh ? "▾ " : "▸ ") + "Turning now</span><span class=gi><b>" + bad + " for the worse</b>, <i>" + (all.length - bad) + " for the better</i></span><span class=gy>" + (sh ? "since" : "") + "</span></button><div class='grp" + (sh ? "" : " shut") + "'>" +
      some.map(function (id) {
        var z = r[id], f = def(id), likely = z.k === "likely", w = z.d > 0 ? "up" : "down", on = isOn(id);
        var f1 = function (v) { return (v < 0 ? "−" : "+") + Math.abs(v).toLocaleString("en-US", { maximumFractionDigits: Math.abs(v) >= 100 ? 0 : Math.abs(v) >= 1 ? 1 : 2, minimumFractionDigits: Math.abs(v) >= 100 ? 0 : Math.abs(v) >= 1 ? 1 : 2 }) + (z.p ? "%" : ""); };
        return "<div class=trow><button type=button class='go" + (on ? " on" : "") + "' data-turn='" + id + "' title='" + esc(f.n + ": " + (z.p ? "percent change" : "change") + " from a year ago " + f1(z.y) + (num(z.f) ? ", about " + f1(z.f) + " in three months at its own long-run pace" : "") + ". Press to open its window on the change from a year ago.") + "'><span class=nm>" + (on ? "✓ " : "") + (tags() && tags().get(id) ? "<span" + tags().mark(id) + ">" + esc(f.n) + "</span>" : esc(f.n)) + "<span class=sc>on a year " + f1(z.y) + (num(z.f) ? ", in 3 months " + f1(z.f) : "") + "</span></span><span class='v " + (z.d === f.bad ? "hot" : "cool") + "'>" + (z.d > 0 ? "▲ " : "▼ ") + (likely ? w + " likely" : z.k === "turning" ? "turning " + w : "turned " + w) + "</span><span class=y>" + say((z.w * 7 + 1) * DAY).replace(/, \d+$/, "") + "</span></button></div>";
      }).join("") + (all.length > some.length ? "<button type=button class=more>Show all " + all.length + "</button>" : "") +
      "<div class=foot>" + turnFoot() + "</div></div></div>";
  }
  function turnFoot() {
    var p = ((DOC.tn || {}).pooled || {}).since, q = ((DOC.tn || {}).pooled || {}).before; if (!p || !q) return "";
    return "The change from a year ago, judged every Friday, on all of these together since 2011. Turning (the line changes color): " + p.early_lag + " weeks after the turn in the middle case, " + p.early_false + " of 100 false. Turned (the arrow): " + p.sure_lag + " weeks after, " + p.sure_false + " of 100 false. Likely (amber): the numbers of a year ago point the other way; the line then went that way over three months " + p.likely + " of 100 times (" + q.likely + " before 2011), but only " + p.likely_caught + " of 100 turns get one. Waiting for it to cross zero was " + p.zero_lag + " weeks late and missed " + (100 - p.zero_caught) + " of 100 turns. Each window shows its own record. None of this called the S&amp;P 500 itself better than luck.";
  }
  function foot() {
    var d = DOC.dr, k = d && d.score ? Object.keys(d.score) : [], n = k.filter(function (id) { return d.score[id].v === "held" || d.score[id].v === "edge"; }).length;
    return "Red: in the fifth of its own past that is said to come before trouble. Green: in the fifth that is said to come before rises. The right column is the change from a year ago." +
      (k.length ? " The small line is the test on past moves: of 100 pairs of days, how many it put in the right order six months ahead and before falls of 10%, 1996 to 2010 / since 2011; 50 is a coin. Of " + k.length + " gauges asked " + d.tried + " questions, " + n + " held up in both periods, and some would by luck alone. Leaving stocks while one stood in its cautious fifth earned more than simply holding in both periods for " + ((d.beat || []).length ? "only " + d.beat.length + " of them (" + d.beat.filter(def).map(function (id) { return esc(def(id).n); }).join(", ") + ")" : "none of them") + ", and averaging them all called direction no better." : " Tested since 1996, none of these reliably calls S&amp;P 500 falls on its own; press an i for its record.");
  }
  function paint() { if (!menu || !menu.classList.contains("on")) return; var b = menu.querySelector(".body"), y = b.scrollTop; b.innerHTML = menuHtml(); b.scrollTop = y; }
  function fill() {                                // today's readings, one document after the other so the chart keeps its own pace
    var ks = ["dr", "tn"].filter(function (k) { return !DOC[k] && !(FAIL[k] && Date.now() - FAIL[k] < 60000); }); GROUPS.forEach(function (g) { g[1].forEach(function (id) { (def(id).lite ? [] : def(id).need || []).forEach(function (k) { if (ks.indexOf(k) < 0 && !DOC[k] && !(FAIL[k] && Date.now() - FAIL[k] < 60000)) ks.push(k); }); }); });
    var lane = function () { var k = ks.shift(); if (!k || !menu || !menu.classList.contains("on")) return; load(k).then(paint, paint).then(lane); };
    lane(); lane(); lane();
  }
  function place() { if (!btn || !menu) return; var r = btn.getBoundingClientRect(), w = menu.offsetWidth || 440; menu.style.left = Math.max(8, Math.min(r.left, W.innerWidth - w - 8)) + "px"; menu.style.top = Math.max(8, r.bottom + 4) + "px"; menu.style.maxHeight = Math.max(240, W.innerHeight - r.bottom - 16) + "px"; }
  function openTurn(id) {                          // the list speaks of the change from a year ago, so the window opens on it
    if (!W.jhToggleIndicator) return;
    if (!isOn(id) && W.JHIndYoY && W.JHIndYoY.setMode) { try { if (!W.JHIndYoY.modes()[id]) { var m = JSON.parse(W.localStorage.getItem("jh-ind-yoy") || "{}") || {}; m[id] = "pct"; W.localStorage.setItem("jh-ind-yoy", JSON.stringify(m)); } } catch (e) {} if (IT()) IT().want(id, true); }
    W.jhToggleIndicator(id);
  }
  function shutMenu() { if (menu) menu.classList.remove("on"); if (tags()) tags().shut(); if (btn) btn.setAttribute("aria-expanded", "false"); }
  function open() {
    css();
    if (!menu) {
      menu = D.createElement("div"); menu.id = "jhsp-menu"; menu.innerHTML = "<div class=find><input type=search placeholder='Find an indicator' aria-label='Find an S&amp;P 500 indicator' autocomplete=off></div><div class=body></div>"; D.body.appendChild(menu);
      menu.querySelector("input").addEventListener("input", function () { FIND = this.value; menu.querySelector(".body").scrollTop = 0; paint(); });
      menu.addEventListener("click", function (e) {
        e.stopPropagation(); var q = e.target.closest ? function (s) { return e.target.closest(s); } : function () { return null; };
        var T = tags(), p = T ? T.press(e.target) : "";
        if (p) {
          paint();
          var row = menu.querySelector("[data-row='" + p.id + "']"), next = row && row.nextElementSibling, see = !p.moved && next && next.classList.contains("jhkt-s") ? next : row;
          if (see && see.scrollIntoView) see.scrollIntoView({ block: "nearest" });
          var dot = row && row.querySelector(".jhkt"); if (dot && dot.focus) dot.focus({ preventScroll: true });
          return;
        }
        var i = q("[data-nfo]"); if (i) return card(i.getAttribute("data-nfo"));
        if (q(".more")) { ALLTURNS = true; return paint(); }
        var n = q("[data-turn]"); if (n) { openTurn(n.getAttribute("data-turn")); paint(); setTimeout(paint, 80); return; }
        var g = q("[data-group]"); if (g) { flip(g.getAttribute("data-group")); return paint(); }
        if (q(".off")) { GROUPS.forEach(function (g) { g[1].forEach(function (id) { if (isOn(id)) W.jhToggleIndicator(id, false); }); }); return paint(); }
        var b = q("[data-id]"); if (b && W.jhToggleIndicator) { W.jhToggleIndicator(b.getAttribute("data-id")); paint(); setTimeout(paint, 80); }
      });
    }
    var m = D.getElementById("menu"); if (m) m.className = "menu";
    ["jhk-menu", "jhv-menu"].forEach(function (x) { var n = D.getElementById(x); if (n) n.classList.remove("on"); });
    if (tags()) { tags().shut(); tags().pull(); }        // a tag set on another device
    menu.classList.add("on"); btn.setAttribute("aria-expanded", "true"); paint(); place(); fill();
  }
  function shut() { var c = D && D.getElementById("jhsp-card"); if (c) c.parentNode.removeChild(c); }
  function verdict(id) {
    var f = def(id), s = score(id), z = s.q["6m"], y = s.q.fall, g = ((DOC.dr || {}).gauges || {})[id] || {}, t = DIR[s.v];
    return t.charAt(0).toUpperCase() + t.slice(1) + "." + (num(z[4]) && num(z[5]) ? " Since 2011 the S&P 500 moved " + sgn(z[4]) + "% on average in the six months after its most hopeful fifth of readings, usual " + sgn(z[5]) + "%." : "") +
      (num(y[4]) && num(y[5]) ? " After its least hopeful fifth it fell 10% or more " + Math.round(y[4]) + "% of the time, usual " + Math.round(y[5]) + "%." : "") + (s.c && num(s.c[1]) && DOC.dr.hold ? " Leaving stocks for Treasury bills while it stood in that fifth earned " + s.c[1].toFixed(1) + "% a year since 2011" + (num(s.c[0]) ? " and " + s.c[0].toFixed(1) + "% before" : "") + ", simply holding " + DOC.dr.hold[1].toFixed(1) + "%" + (num(s.c[0]) ? " and " + DOC.dr.hold[0].toFixed(1) + "%" : "") + "." : "") + (g.r ? " Its publisher redraws the past, so the score may flatter it." : "");
  }
  function cardHtml(id) {
    var f = def(id), o = look(id), r = RECORD[id], sc = score(id), h = "<div class=t><span>" + esc(f.n) + "</span><button type=button class=x aria-label=Close>×</button></div>";
    if (o) h += "<div class='big" + (hot(o, f) ? " hot" : cool(o, f) ? " cool" : "") + "'>" + esc(brief(f, o)) + "</div><div class=q>" + esc((pair(f) ? f.two[0] + " / " + f.two[1].toLowerCase() + ", " : num(o.n) ? fmt(f, o.now) + " of them, " : "") + say(o.last) + (num(o.ago) ? ". A year ago " + before(f, o) + (f.trend && num(o.grow) ? ", " + change(f, o) + " since" : "") : "") + (where(o, f) ? ". " + (f.add ? "Both together: " : "") + where(o, f).replace(/^./, function (c) { return f.add ? c : c.toUpperCase(); }) : "")) + ".</div>";
    h += "<p>" + esc(f.what) + "</p>";
    if (sc) {
      h += "<table><tr><th>Right order, of 100 pairs of days</th><th>1996 to 2010</th><th>Since 2011</th></tr>" + ASKS.concat(f.lite ? [["fall", "Falls of 10% within 6 months"]] : []).map(function (k) {
        var z = sc.q[k[0]]; return "<tr><td>" + (k[0] === "fall" ? k[1] : "S&amp;P 500 " + k[1] + " ahead") + "</td><td>" + (num(z[0]) ? Math.round(z[0]) : "no data") + "</td><td>" + (num(z[1]) ? Math.round(z[1]) : "no data") + "</td></tr>";
      }).join("") + "</table><div class=q>" + esc("50 is a coin. " + verdict(id)) + "</div>";
    }
    if (r) {
      h += "<table><tr><th>S&amp;P 500 falls 10% or more within six months</th><th>Stressed</th><th>Usual</th></tr>";
      [[r.e, "to 2010"], [r.l, "to now"]].forEach(function (z) { if (z[0]) h += "<tr><td>" + z[0][3] + " " + z[1] + "</td><td>" + (num(z[0][0]) ? Math.round(z[0][0]) + "%" : "never there") + "</td><td>" + Math.round(z[0][1]) + "%</td></tr>"; });
      h += "</table><div class=q>Stressed means the worst fifth of its own past at the time. " + (r.v === "short" ? "One stretch only, too short to judge." : r.v === "held" || r.v === "hint" ? HELD : "It did not hold up in both periods: read it as a picture of stress, not as a call that a fall is coming.") + "</div>";
    }
    var T = IT(), dd = T && (f.need || []).every(function (k) { return DOC[k]; }) ? data(id) : null, tr = dd ? T.calc(dd.t, dd.v, "pct", Date.now() / 1000) : null;
    if (tr) h += "<p><b>How its change from a year ago turns</b></p>" + T.words(tr, "", f.bad).split("\n").map(function (x) { return "<p class=q>" + esc(x) + "</p>"; }).join("");
    return h + "<p class=q>" + esc((f.lite ? "Source: " + f.src + ", worked out by JustHodl. Updated " : "Source: " + f.src + ". Updated ") + f.every + (o ? ". Starts " + say(o.first) : "") + ".") + "</p>";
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
  var api = { version: VERSION, ids: Object.keys(DEF), def: def, groups: GROUPS, shown: groups, record: RECORD, score: score, glance: glance, scored: scored, draw: draw, data: data, need: need, tip: tip, places: places, mapBars: mapBars, menuHtml: menuHtml, cardHtml: cardHtml, fmt: fmt, card: card, open: open, close: function () { shutMenu(); shut(); }, reads: reads,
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
