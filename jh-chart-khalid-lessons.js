/* jh-chart-khalid-lessons.js 1.1.0 (2027-01-01) - "What your videos teach", a tool in the Khalid menu on chart.html.
   Khalid, Jan 1 2027 06:04 UTC: "Now that we have the transcripts from my youtube videos. Analyze them ... improve my existing indicators or
   create new ones: it should help you indentify the beginning of an explosive bull market trend, accumulation, distribution, identify tops.
   Identify when a trend is about to end."
   Nine signs the videos teach that held up on US stocks before 2011 and since, marked in a strip over the price on any daily stock chart,
   each with its record; where they show today; and the famous rules that failed. The rules are the same as scripts/khalid_ind/lessons.py
   (tests/chart-khalid-lessons.test.js holds the two against each other); the record comes from data/khalid-indicators/lessons.json.
   Marks sit in their own strip at the top of the chart, never on the bars (his word, Jan 1 2027 06:08 UTC).
   jh-reskin-skip: its colours carry meaning. */
(function () {
  "use strict";
  var VERSION = "1.1.0", KEY = "jh-khalid-lessons", W = typeof window !== "undefined" ? window : null, D = W ? W.document : null, N = NaN;
  function num(x) { return typeof x === "number" && isFinite(x); }

  /* ---- arithmetic, nothing later than the day it is for (scripts/khalid_ind/tape.py) */
  function full(n, v) { var a = new Array(n), i; for (i = 0; i < n; i++) a[i] = v; return a; }
  function map(a, f) { var o = new Array(a.length), i; for (i = 0; i < a.length; i++) o[i] = f(a[i], i); return o; }
  function lag(a, k) { return map(a, function (_, i) { return i >= k ? a[i - k] : N; }); }
  function mean(a, k) { var s = 0, o = full(a.length, N), i, z = function (x) { return x === x ? x : 0; }; for (i = 0; i < a.length; i++) { s += z(a[i]); if (i >= k) s -= z(a[i - k]); if (i >= k - 1) o[i] = s / k; } return o; }
  function top(a, k) {
    var q = [], o = full(a.length, N), i, bad = -1;
    for (i = 0; i < a.length; i++) { if (a[i] !== a[i]) bad = i; while (q.length && !(a[q[q.length - 1]] > a[i])) q.pop(); q.push(i); if (q[0] <= i - k) q.shift(); if (i >= k - 1 && bad <= i - k) o[i] = a[q[0]]; }
    return o;
  }
  function low(a, k) { return map(top(map(a, function (x) { return -x; }), k), function (x) { return -x; }); }
  function spread(a, k) { var m = mean(a, k), q = mean(map(a, function (x) { return x * x; }), k); return map(m, function (x, i) { return Math.sqrt(Math.max(q[i] - x * x, 0)); }); }
  function first(lit, gap) { var o = [], was = -1e9, i; for (i = 0; i < lit.length; i++) if (lit[i]) { if (i - was > gap) o.push(i); was = i; } return o; }

  /* bars: daily [{time, open, high, low, close, volume}]; flag(day) -> the S&P 500's state that day (1 above its 200-day average, 2 at a
     six-month high, 4 at a two-month low) -> {sign: [places]}, only on days the stock was traded enough */
  function signs(bars, flag, year) {
    var n = bars.length, g = function (k) { return bars.map(function (b) { return b[k]; }); }, c = g("close"), h = map(g("high"), function (x, i) { return num(x) ? Math.max(x, c[i]) : c[i]; }), l = map(g("low"), function (x, i) { return num(x) ? Math.min(x, c[i]) : c[i]; }), v = map(g("volume"), function (x) { return num(x) ? x : 0; });
    var r = map(c, function (x, i) { return i ? Math.log(x / c[i - 1]) : 0; }), vol = spread(r, 63), v50 = lag(mean(v, 50), 1), rv = map(v, function (x, i) { return x / v50[i]; });
    var hi = lag(top(h, 252), 1), lo = lag(low(l, 252), 1), a50 = mean(c, 50), a200 = mean(c, 200), ch = top(c, 252), c1 = lag(c, 1), M = map(bars, function (b) { return flag(Math.floor(b.time / 86400)); });
    var trend = lag(map(c, function (x, i) { return x > a50[i] && a50[i] > a200[i] && x / lo[i] - 1 >= .3; }), 3), c15 = lag(c, 15), h20 = top(h, 20), h20b = lag(h20, 20), l20 = low(l, 20), l20b = lag(l20, 20), v5 = mean(v, 5), loud = top(map(rv, function (x) { return x >= 2 ? 1 : 0; }), 5), rmin = lag(low(r, 126), 1);
    var RH = lag(top(h, 100), 3), RL = lag(low(l, 100), 3), s = lag(c, 102), e = lag(c, 3), before = lag(top(h, 189), 103), dip = top(map(l, function (x, i) { return x < RL[i] * .995 ? 1 : 0; }), 3), c129 = lag(c, 129), hi3 = lag(hi, 3), is = function (f) { return map(c, function (x, i) { return f(i, x); }); };
    var lit = {
      run: first(is(function (i, x) { var q = x / c15[i] - 1; return x >= ch[i] && q >= 6 * vol[i] && q >= .25 && x / lo[i] >= 1.6 && loud[i] > 0; }), 20),
      fresh: first(is(function (i, x) { return x >= ch[i]; }), 120),
      rest: first(is(function (i, x) { var q = x / h20[i] - 1; return trend[i] === true && q <= -.05 && q >= -.12 && v5[i] / v50[i] < .8 && x > c1[i] && x > a50[i]; }), 10),
      left: first(is(function (i, x) { return !!(M[i] & 2) && x <= 1.03 * lo[i]; }), 20),
      spring: first(is(function (i, x) { var w = RH[i] / RL[i] - 1; return Math.abs(e[i] / s[i] - 1) < .35 * w && w < 9 * vol[i] * Math.sqrt(5) && w > .04 && RL[i] / before[i] - 1 <= -.25 && s[i] / before[i] - 1 <= -.15 && dip[i] > 0 && x > RL[i] * 1.005 && x > c1[i]; }), 20),
      sinks: first(is(function (i, x) { return !!(M[i] & 4) && x <= lo[i]; }), 20),
      turned: first(is(function (i) { return trend[i] === true && h20[i] < h20b[i] * .99 && l20[i] < l20b[i]; }), 20),
      halfback: first(is(function (i, x) { var a = e[i], b = c129[i]; return a / b >= 1.2 && x <= a - .5 * (a - b) && a >= .9 * hi3[i]; }), 20),
      worst: first(is(function (i) { return trend[i] === true && r[i] <= rmin[i] && r[i] < -2.5 * vol[i] && rv[i] >= 2; }), 20)
    };
    var adv = mean(map(c, function (x, i) { return x * v[i]; }), 63), ok = map(bars, function (b, i) { var y = year ? year(b) : new Date(b.time * 1000).getUTCFullYear(); return i >= 260 && adv[i] >= 5e6 * Math.pow(1.06, y - 2026) && v[i] > 0 && num(M[i]); });
    for (var i = 1; i < n; i++) { var q = c[i] / c[i - 1] - 1; if (Math.abs(q) > .6 && (q > 4 || (i + 1 < n && Math.abs((1 + q) * (c[i + 1] / c[i]) - 1) < .1))) for (var k = Math.max(0, i - 5); k < Math.min(n, i + 6); k++) ok[k] = false; }
    Object.keys(lit).forEach(function (id) { lit[id] = lit[id].filter(function (i) { return ok[i] && (id === "turned" ? !(M[i] & 1) : !!(M[i] & 1)); }); });
    return lit;
  }
  /* market: {d0, gap, is} -> flag(day): the last session at or before that day, null before the first */
  function flags(m) {
    var t = m.d0, days = m.gap.map(function (g) { t += g; return t; }), z = m.is, start = 200;
    return function (d) { var a = 0, b = days.length; while (a < b) { var k = (a + b) >> 1; if (days[k] <= d) a = k + 1; else b = k; } return a <= start || d - days[a - 1] > 8 ? null : +z[a - 1]; };
  }
  var DAYS = { m1: 21, m3: 63, m6: 126 }, SAY = { m1: "1 month", m3: "3 months", m6: "6 months" };
  var api = { version: VERSION, signs: signs, flags: flags, mean: mean, top: top, low: low, first: first };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  if (!W || !D) return;
  W.JHKhalidLessons = api;

  var DOC = null, FLAG = null, NAMES = null, on = false, S = { chart: null, bars: null, series: null, n: 0 }, MEMO = { bars: null, lit: null }, pick = "";
  try { on = W.localStorage.getItem(KEY) === "1"; } catch (e) {}
  var SHORT = { run: "fast run", fresh: "new high", rest: "quiet rest", left: "left behind", spring: "spring", sinks: "new low", turned: "lower high and low", halfback: "half the rise gone", worst: "biggest drop" }, GREEN = "#26a69a", RED = "#ef5350";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function view() { try { return W.jhGetView ? W.jhGetView() : {}; } catch (e) { return {}; } }
  function key(s) { return String(s || "").toUpperCase().replace(/^.*:/, "").replace(/[^A-Z0-9]/g, ""); }
  function get() {
    return DOC ? Promise.resolve(DOC) : W.fetch("/data/khalid-indicators/lessons.json", { cache: "no-store" }).then(function (r) { if (!r.ok) throw 0; return r.json(); }).then(function (d) {
      DOC = d; FLAG = flags(d.market); NAMES = {}; d.names.split(" ").forEach(function (t) { NAMES[key(t)] = 1; }); return d;
    });
  }
  function stock() { var v = view(); return !!(NAMES && NAMES[key(v.symbol)]); }
  function found() {                                 // the signs on the bars on screen, worked out once
    var B = W.lastBars || [], v = view();
    if (!DOC || v.tf !== "1d" || B.length < 300 || !stock()) return null;
    if (MEMO.bars !== B) { var g = B.filter(function (b) { return b && num(b.close) && b.close > 0; }); MEMO = { bars: B, used: g, lit: signs(g, FLAG) }; }
    return MEMO;
  }
  function pts(x) { return (x > 0 ? "+" : x < 0 ? "\u2212" : "") + Math.abs(x).toFixed(1); }

  /* ---- the strip over the price */
  function wipe() { if (S.series && S.chart) { try { S.chart.removeSeries(S.series); } catch (e) {} } S = { chart: null, bars: null, series: null, n: 0 }; }
  function paint() {
    var ch = W.jhDeskChart, B = W.lastBars || [];
    if (!on || !ch || B.length < 2) { if (S.series) wipe(); return; }
    if (S.chart === ch && S.bars === B) { words(); return; }
    wipe(); S = { chart: ch, bars: B, series: null, n: 0 };
    get().then(function () {
      if (S.bars !== B || W.jhDeskChart !== ch) return;
      var f = found(); if (!f) return;
      var m = []; Object.keys(f.lit).forEach(function (id) { f.lit[id].forEach(function (i) { var good = DOC.signs[id].side === "good"; m.push({ time: f.used[i].time, position: "inBar", shape: "square", color: good ? GREEN : RED, size: .7, id: id }); }); });
      m.sort(function (a, b) { return a.time - b.time; });
      try {
        var s = ch.addLineSeries({ priceScaleId: "jhkl", color: "rgba(0,0,0,0)", lineWidth: 1, lastValueVisible: false, priceLineVisible: false, crosshairMarkerVisible: false, autoscaleInfoProvider: function () { return { priceRange: { minValue: 0, maxValue: 1 } }; } });
        s.priceScale().applyOptions({ visible: false, scaleMargins: { top: .01, bottom: .95 } });
        s.setData(f.used.map(function (b) { return { time: b.time, value: .5 }; })); S.marks = m; S.series = s; S.n = m.length; S.words = null; words();
      } catch (e) {}
    }, function () { S = { chart: null, bars: null, series: null, n: 0 }; });
  }
  function words() {                                 // a name stands beside its mark as long as it has room, about a tenth of the chart
    if (!S.series || !S.marks) return;
    var v = null; try { v = S.chart.timeScale().getVisibleRange(); } catch (e) {} if (!v) return;
    var k = v.from + "|" + v.to; if (k === S.words) return; S.words = k;
    var room = (v.to - v.from) * (W.innerWidth < 700 ? .3 : .12), M = S.marks;
    try { S.series.setMarkers(M.map(function (q, i) { var far = (i ? q.time - M[i - 1].time : 1e12) > room && (i + 1 < M.length ? M[i + 1].time - q.time : 1e12) > room; return { time: q.time, position: q.position, shape: q.shape, color: q.color, size: q.size, text: far && q.time >= v.from && q.time <= v.to ? SHORT[q.id] : "" }; })); } catch (e) {}
  }
  function mark(x) { on = x; try { W.localStorage.setItem(KEY, x ? "1" : ""); } catch (e) {} paint(); if (W.jhKhalid && W.jhKhalid.paint) W.jhKhalid.paint(); }

  /* ---- the panel */
  function when(d) { return new Date(d * 864e5).toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" }); }
  function bars2(s) {                                // points against similar stocks: before 2011 in gray, since then in colour
    var a = s.early[s.span][0], b = s.late[s.span][0], X = function (v) { return 62 + Math.max(-9, Math.min(9, v)) / 9 * 58; }, r = function (v, y, c) { return "<rect x=" + Math.min(X(0), X(v)).toFixed(1) + " y=" + y + " width=" + Math.max(1, Math.abs(X(v) - X(0))).toFixed(1) + " height=7 rx=1.5 fill='" + c + "'/>"; };
    return "<svg viewBox='0 0 124 22' width=124 height=22 role=img aria-label='" + pts(a) + " before 2011, " + pts(b) + " since'>" + r(a, 2, "#868b99") + r(b, 12, b > 0 ? GREEN : RED) + "<line x1=62 x2=62 y1=0 y2=22 stroke='rgba(134,139,153,.6)'/></svg><div><i>" + pts(a) + " before 2011</i></div><div>" + pts(b) + " since, over " + SAY[s.span] + "</div>";
  }
  function open() {
    var T = W.JHKhalidTools; if (T) { T.css(); T.close(); } css();
    var p = D.createElement("div"); p.id = "jhkt-then"; p.className = "mv kl"; p.setAttribute("role", "dialog"); p.setAttribute("aria-label", "What your videos teach");
    p.innerHTML = "<div class=khi-top><b>What your videos teach</b><button type=button class=khi-x aria-label=Close>×</button></div><div class=jhkt-body>Working it out…</div>";
    D.body.appendChild(p);
    p.addEventListener("click", function (e) {
      e.stopPropagation(); var t = e.target, o;
      if (t.classList.contains("khi-x")) { p.remove(); return; }
      if (t.closest("[data-mark]")) { mark(!on); draw(p); return; }
      if ((o = t.closest("[data-go]")) && W.jhGoSymbol) { p.remove(); W.jhGoSymbol(o.getAttribute("data-go"), "chart"); return; }
      if ((o = t.closest("[data-now]"))) { pick = o.getAttribute("data-now"); draw(p); return; }
      if ((o = t.closest("[data-card]")) && W.JHKhalidInd) { W.JHKhalidInd.card(o.getAttribute("data-card")); }
    });
    get().then(function () { setTimeout(function () { draw(p); }, 20); }, function () { p.querySelector(".jhkt-body").textContent = "The lessons could not be read, try again in a minute."; });
  }
  function draw(p) {
    var v = view(), nm = esc(v.symbol || "this symbol"), f = found(), ids = Object.keys(DOC.signs), body = p.querySelector(".jhkt-body"), keep = body.scrollTop, last = null, up = DOC.market.up;
    if (f) ids.forEach(function (id) { var z = f.lit[id]; if (z.length && (!last || z[z.length - 1] > last.i)) last = { id: id, i: z[z.length - 1] }; });
    var ago = last ? f.used.length - 1 - last.i : 0, s = last && DOC.signs[last.id], live = last && ago <= 21 && (s.side === "bad" || up), moved = last ? (f.used[f.used.length - 1].close / f.used[last.i].close - 1) * 100 : 0, say;
    if (v.tf !== "1d") say = "Switch the chart to daily bars to see these signs on " + nm + ".";
    else if (!stock()) say = "These signs are for US stocks. On funds, indexes and coins they have no record worth using, so " + nm + " gets no marks.";
    else if (!f) say = nm + " needs more than a year of daily prices first.";
    else if (!last) say = nm + " has shown none of these signs yet.";
    else if (live) say = nm + (s.side === "good" ? " shows a good sign: " : " shows a warning: ") + "<b class=" + (s.side === "good" ? "v-held" : "kl-bad") + ">" + esc(s.name.toLowerCase()) + "</b>, " + (ago ? ago + (ago > 1 ? " sessions" : " session") + " ago" : "at the last close") + ". It is " + pts(moved) + "% since.";
    else say = nm + " shows none of them now. The last was " + esc(s.name.toLowerCase()) + " on " + when(Math.floor(f.used[last.i].time / 86400)) + ", and it is " + pts(moved) + "% since.";
    if (!pick || !DOC.now[pick]) pick = last && live ? last.id : ids.filter(function (id) { return DOC.now[id].length; })[0] || ids[0];
    var L = DOC.now[pick], by = {}, NAME = { accumulation: "Accumulation", start: "The start of a big rise", distribution: "Distribution", top: "Tops", end: "The end of a trend" }, m = DOC.signs.run.money;
    DOC.failed.forEach(function (x) { (by[x.of] = by[x.of] || []).push(x.name); });
    body.innerHTML = "<p data-say>" + say + "</p><p>The S&P 500 is " + (up ? "above its 200-day average, so the good signs count." : "under its 200-day average now. None of the good signs worked at such times, so no new ones are marked until it is back above.") + "</p>" +
      "<button type=button class=jhkt-b data-mark>" + (on ? "Stop marking them on the chart" : "Mark them on the chart") + "</button>" +
      "<div class=jhkt-t><table><tr><th>The sign</th><th>Against similar stocks, in points</th><th>On " + nm + "</th></tr><tr data-sp><td><b>S&P 500, simply held</b><div><i>What every sign has to beat as money.</i></div></td><td><div><i>" + pts(m.spx_early) + "% a year before 2011</i></div><div>" + pts(m.spx_late) + "% a year since</div></td><td>–</td></tr>" + ids.map(function (id) {
        var q = DOC.signs[id], z = f ? f.lit[id] : [];
        return "<tr data-kl='" + id + "'><td><b class=" + (q.side === "good" ? "v-held" : "kl-bad") + ">" + esc(q.name) + "</b><div><i>" + esc(q.what) + "</i></div></td><td>" + bars2(q) + "<div><i>as money since 2011: " + pts(q.money.late) + "% a year</i></div></td><td>" + (z.length ? z.length + (z.length > 1 ? " times" : " time") + "<div><i>last " + when(Math.floor(f.used[z[z.length - 1]].time / 86400)) + "</i></div>" : "–") + "</td></tr>";
      }).join("") + "</table></div><div class=khi-note>Tested on " + DOC.stocks.toLocaleString("en-US") + " US stocks since 1998, companies that are gone included, against stocks with the same swings and the same last year. As money: bought at the next open, held three months, after costs. The average stock made " + pts(m.all_late) + "% a year that way since 2011 and the S&P 500 " + pts(m.spx_late) + "%, so no sign alone beats holding the index. They help choose between stocks.</div>" +
      "<h5>Where they show today</h5><div class=jhkt-l>" + ids.map(function (id) { return "<button type=button data-now='" + id + "' class='" + (id === pick ? "kl-on" : "") + "'><i style='background:" + (DOC.signs[id].side === "good" ? GREEN : RED) + "'></i>" + esc(SHORT[id]) + "<em>" + DOC.count[id] + "</em></button>"; }).join("") + "</div>" +
      (L.length ? "<div class=jhkt-t><table data-list='" + pick + "'><tr><th>Stock</th><th>Shown on</th><th>Since then</th></tr>" + (DOC.market.ten ? "<tr data-sp><td><b>S&P 500</b><div><i>for comparison</i></div></td><td>" + when(DOC.market.ten[0]) + "</td><td class=" + (DOC.market.ten[1] >= 0 ? "v-held" : "kl-bad") + ">" + pts(DOC.market.ten[1]) + "%</td></tr>" : "") + L.slice(0, 15).map(function (r) { return "<tr><td><button type=button data-go='" + esc(r[0]) + "' title='Open its chart'>" + esc(r[0]) + "</button><div><i>" + esc(r[1]) + (r[5] ? "<br>" + (r[5][2] > 0 ? "<b class=v-held>leads a strong group</b>" : r[5][2] < 0 ? "<b class=kl-bad>trails in a weak group</b>" : "group number " + r[5][0]) : "") + "</i></div></td><td>" + when(r[3]) + "</td><td class=" + (r[4] >= 0 ? "v-held" : "kl-bad") + ">" + pts(r[4]) + "%</td></tr>"; }).join("") + "</table></div><div class=khi-note>" + (DOC.count[pick] > 15 ? "The 15 most traded of " + DOC.count[pick] + ", from" : "From") + " the last ten sessions up to " + esc(DOC.as_of) + "." + (!up && DOC.signs[pick].side === "good" ? " They came while the S&P 500 was still above its 200-day average; now that it is under, they have no record to lean on." : "") + "</div>" : "<div class=khi-note>No stock showed this one in the last ten sessions up to " + esc(DOC.as_of) + ".</div>") +
      "<h5>What they say about the whole market</h5><p>" + ["leadersbreak", "outfail", "sellingside"].map(function (id) { var g = W.JHKhalidInd && W.JHKhalidInd.item ? W.JHKhalidInd.item(id) : null; return g ? "<button type=button class=jhkt-b data-card='" + id + "'>" + esc(g.name) + ": " + Math.round(g.today.v) + " of 100</button> " : ""; }).join("") + "</p>" +
      "<h5>Taught often, but it didn't hold up</h5><ul class=kl-no>" + Object.keys(NAME).filter(function (k) { return by[k]; }).map(function (k) { return "<li><b>" + NAME[k] + ":</b> " + by[k].map(function (x) { return esc(x.charAt(0).toLowerCase() + x.slice(1)); }).join("; ") + ".</li>"; }).join("") + "</ul><div class=khi-note>" + DOC.tried + " ways of writing the videos' rules were asked of history. Some of what passed may still be luck.</div>";
    body.scrollTop = keep; p.setAttribute("data-rows", String(ids.length)); p.setAttribute("data-marks", String(f ? ids.reduce(function (t, id) { return t + f.lit[id].length; }, 0) : 0));
  }
  function css() {
    if (D.getElementById("jhkl-css")) return; var s = D.createElement("style"); s.id = "jhkl-css";
    s.textContent = "#jhkt-then .kl-bad{color:#ef5350}#jhkt-then.kl .kl-on{border-color:#f0b429}#jhkt-then.kl td i{font-style:normal;color:#868b99;font-size:12px}#jhkt-then.kl .kl-no{margin:4px 0;padding-left:18px}#jhkt-then.kl .kl-no li{margin:3px 0}#jhkt-then.kl .jhkt-l i{height:8px;width:8px;border-radius:2px}";
    (D.head || D.documentElement).appendChild(s);
  }
  Object.assign(api, { open: open, mark: mark, state: function () { return { on: on, drawn: !!S.series, n: S.n }; }, lit: function () { var f = found(); return f && f.lit; } });
  setInterval(paint, 700);
})();
