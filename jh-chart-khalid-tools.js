/* jh-chart-khalid-tools.js 1.4.0 (2027-01-01) - chart tools built from what Khalid's brain notes come back to, for the Khalid menu on chart.html.
   Khalid, Dec 28 2026 18:41 UTC: "you have to keep scanning my brain to read the notes to determine if there are any new indicators or
   chart tools you can build. Test them first and give them a score like you did with khalid indicators".

   1. Shade the chart: any of his indicators painted behind the price of whatever is on the chart, wherever it stood high, with a score
      worked out for that symbol: what came after its high readings before 2011 and since, against the usual, and how easily luck
      does as well (the same test as scripts/khalid_ind/trial.py, on this symbol's own daily bars).
   2. Then and now: his notes measure the present against 2008, 2000, 2020 again and again. Today's path laid over the S&P 500's path
      into and out of each big top since 1998, each with how alike it is, and the tested record of whether looking alike ever
      meant anything (the indicator "Looks like a past top").
   3. Your levels: the round numbers his notes watch (the VIX at 30, the 10-year at 5%, the curve at zero): where each stands, what
      the S&P 500 did after each time it was passed, tested the same way, and drawn on the matching chart when he wants.
   4. What it moves with (Dec 29 2026, the daily pass over his notes): how closely the symbol on the chart has gone with the dollar, yields,
      Fed money, oil, fear and the other things his notes tie markets to, over the last year, against its usual, since 1996, and which
      links broke. Its record: does a link last another year, does a broken one come back (scripts/khalid_ind/tools.py, links).
   5. How it takes a fall (Dec 31 2026, the daily pass): crises are what his notes come back to most. What the symbol on the chart did in
      every fall of 10% or more of the S&P 500, how hard it should take the next one, and how often such a guess was right
      (scripts/khalid_ind/tools.py, falls_file). The falls can be marked on the chart.
   6. What your videos teach (Jan 1 2027): the signs of his videos that held up, in a file of its own, jh-chart-khalid-lessons.js.
   7. The group first (Jan 1 2027): is the stock a leader of a strong group or a laggard of a weak one, in jh-chart-khalid-group.js.
   jh-chart-khalid.js loads this file and draws the rows; nothing here changes the engine or its files.
   jh-reskin-skip: its colours carry meaning. */
(function () {
  "use strict";
  var VERSION = "1.4.0", KEY = "jh-khalid-shade", HIGH = 80, SPLIT = Date.UTC(2011, 0, 1) / 1000, START = Date.UTC(1996, 0, 1) / 1000;
  var W = typeof window !== "undefined" ? window : null, D = W ? W.document : null;
  function num(x) { return typeof x === "number" && isFinite(x); }

  /* ---------------------------------------------------------------- the test, on any symbol's daily bars (pure) */
  function ranks(a) {
    var n = a.length, o = [], r = new Array(n), i, j, k;
    for (i = 0; i < n; i++) o.push(i);
    o.sort(function (x, y) { return a[x] - a[y]; });
    for (i = 0; i < n; i = j) { j = i; while (j < n && a[o[j]] === a[o[i]]) j++; for (k = i; k < j; k++) r[o[k]] = (i + j - 1) / 2 + 1; }
    return r;
  }
  /* what came next on each day, null where the future isn't complete */
  function outcome(px, claim) {
    var n = claim.n, T = px.length, y = new Array(T).fill(null), i, j;
    if (claim.what.indexOf("fall") === 0) {
      var cut = 1 - (+claim.what.slice(4)) / 100;
      for (i = 0; i < T - n; i++) { y[i] = 0; for (j = i + 1; j <= i + n; j++) if (px[j] <= px[i] * cut) { y[i] = 1; break; } }
    } else for (i = 0; i < T - n; i++) y[i] = (px[i + n] / px[i] - 1) * 100;
    return y;
  }
  function erfc(x) { var t = 1 / (1 + .3275911 * Math.abs(x)), r = t * (.254829592 + t * (-.284496736 + t * (1.421413741 + t * (-1.453152027 + t * 1.061405429)))) * Math.exp(-x * x); return x >= 0 ? r : 2 - r; }
  function half(g, y, dir, fall) {
    var n = g.length, i, s;
    if (n < 1008) return null;
    var hi = [], hits = 0;
    for (i = 0; i < n; i++) { hits += fall ? y[i] : 0; if (g[i] >= HIGH) hi.push(y[i]); }
    if (fall && (hits < 20 || n - hits < 20)) return null;
    var rg = ranks(g.map(function (v) { return v * dir; })), f, real;
    if (fall) { var a = hits, b = n - hits, base = a * (a + 1) / 2, at = []; for (i = 0; i < n; i++) if (y[i]) at.push(i);
      f = function (k) { var t = 0; for (var q = 0; q < at.length; q++) t += rg[(at[q] - k + n) % n]; return (t - base) / (a * b) * 100; }; }
    else { var ry = ranks(y), m = (n + 1) / 2, sg = 0, sy = 0; for (i = 0; i < n; i++) { sg += (rg[i] - m) * (rg[i] - m); sy += (ry[i] - m) * (ry[i] - m); }
      var z = Math.sqrt(sg * sy); f = function (k) { var t = 0; for (var q = 0; q < n; q++) t += (rg[(q - k + n) % n] - m) * (ry[q] - m); return 50 + 100 * Math.asin(Math.max(-1, Math.min(1, t / z))) / Math.PI; }; }
    real = f(0);
    var v = [], step = Math.max(4, Math.floor((n - 504) / 600)), better = 0, mean = 0, sd = 0;
    for (s = 252; s < n - 252; s += step) v.push(f(s));
    v.forEach(function (x) { mean += x; if (x >= real - 1e-9) better++; }); mean /= v.length;
    v.forEach(function (x) { sd += (x - mean) * (x - mean); }); sd = Math.sqrt(sd / v.length) || 1e-9;
    var av = function (q) { var t = 0; q.forEach(function (x) { t += x; }); return q.length ? t / q.length * (fall ? 100 : 1) : null; };
    return { order: real, p: Math.max((1 + better) / (1 + v.length), .5 * erfc((real - mean) / sd / Math.SQRT2)), usual: av(y), high: hi.length >= 20 ? av(hi) : null, days: n };
  }
  /* bars: [{time, close}] daily; g: the indicator's reading on each bar (null = none) -> {early, late, verdict} */
  function score(bars, g, claim) {
    var px = bars.map(function (b) { return b.close; }), y = outcome(px, claim), fall = claim.what.indexOf("fall") === 0, E = [[], []], L = [[], []];
    bars.forEach(function (b, i) {
      if (!num(g[i]) || y[i] == null || b.time < START) return;
      if (b.time >= SPLIT) { L[0].push(g[i]); L[1].push(y[i]); } else if (b.time < SPLIT - claim.n * 1.4 * 86400) { E[0].push(g[i]); E[1].push(y[i]); }
    });
    var e = half(E[0], E[1], claim.dir, fall), l = half(L[0], L[1], claim.dir, fall);
    function side(z) { return z.high == null || (z.high - z.usual) * claim.dir > 0; }
    var v = !l ? "short" : !side(l) || (e && !side(e)) ? "none" : !e ? (l.order >= 55 && l.p <= .05 ? "hint" : l.order > 50 ? "short" : "none") : e.order <= 51 || l.order <= 51 ? "none" : e.p <= .05 && l.p <= .05 ? "held" : l.p <= .10 ? "hint" : "none";
    return { early: e, late: l, verdict: v };
  }
  /* how alike two stretches of log prices are, -1 to 1 */
  function alike(a, b) {
    var n = a.length, i, ma = 0, mb = 0, x = 0, y = 0, z = 0;
    for (i = 0; i < n; i++) { ma += a[i]; mb += b[i]; } ma /= n; mb /= n;
    for (i = 0; i < n; i++) { x += (a[i] - ma) * (b[i] - mb); y += (a[i] - ma) * (a[i] - ma); z += (b[i] - mb) * (b[i] - mb); }
    return y && z ? x / Math.sqrt(y * z) : 0;
  }
  /* px: daily closes, newest last; tops: [{id, v: 505 closes in % of the top's, from 252 days before it to 252 after}] */
  function compare(px, tops) {
    var n = px.length; if (n < 504) return null;
    var k = 0, hi = -Infinity, i; for (i = n - 252; i < n; i++) if (px[i] >= hi) { hi = px[i]; k = n - 1 - i; }
    var now = px.slice(n - 253).map(Math.log);
    return { since: k, now: px.slice(n - 253).map(function (v) { return v / hi * 100; }), rows: tops.map(function (t) {
      var w = t.v.slice(k, k + 253); return { id: t.id, r: w.length === 253 && w.every(num) ? alike(now, w.map(Math.log)) : null };
    }).sort(function (a, b) { return (b.r == null ? -9 : b.r) - (a.r == null ? -9 : a.r); }) };
  }

  /* ---- what a chart moves with, the same rules as scripts/khalid_ind/tools.py: links of weekly changes over 52 weeks */
  var YR = 52, STRONG = .3;
  function closes(bars, weeks) {                     // the close known at the end of each week, null where there was none
    var j = -1, out = [];
    weeks.forEach(function (d) { while (j + 1 < bars.length && Math.floor(bars[j + 1].time / 86400) <= d) j++; out.push(j >= 0 && d - Math.floor(bars[j].time / 86400) <= 8 ? bars[j].close : null); });
    return out;
  }
  function changes(v, price) { return v.map(function (x, i) { var p = i ? v[i - 1] : null; return !num(x) || !num(p) ? null : price ? (x > 0 && p > 0 ? Math.log(x / p) : null) : x - p; }); }
  function link(a, b) {
    var out = [], i, k, n, sa, sb, ab, aa, bb;
    for (i = 0; i < a.length; i++) {
      if (i < YR - 1) { out.push(null); continue; }
      n = sa = sb = ab = aa = bb = 0;
      for (k = i - YR + 1; k <= i; k++) if (a[k] != null && b[k] != null) { n++; sa += a[k]; sb += b[k]; ab += a[k] * b[k]; aa += a[k] * a[k]; bb += b[k] * b[k]; }
      var z = Math.sqrt((aa - sa * sa / n) * (bb - sb * sb / n));
      out.push(n >= YR * .8 && z > 0 ? Math.max(-1, Math.min(1, (ab - sa * sb / n) / z)) : null);
    }
    return out;
  }
  function usual(r, i) {                             // the five years before the last one, or null
    if (i < 6 * YR) return null;
    var w = r.slice(i - 5 * YR, i - YR + 1), g = w.filter(num);
    return g.length >= w.length * .9 ? g.reduce(function (t, x) { return t + x; }, 0) / g.length : null;
  }
  /* bars: daily [{time, close}]; doc: links.json -> [{id, name, now, year, usual, broken, r}], the S&P 500 first, then the closest */
  function movers(bars, doc) {
    var px = closes(bars, doc.weeks), rate = bars.some(function (b) { return b.close <= 0; }), mine = changes(px, !rate);
    return doc.rows.map(function (q) {
      var r = link(mine, changes(q.v, q.price)).map(function (x) { return x == null ? null : x * q.side; }), i = r.length - 1;
      while (i > r.length - 4 && !num(r[i])) i--;
      if (!num(r[i]) || Math.abs(r[i]) > .985) return null;                    // too short, or the same thing
      var u = usual(r, i);
      return { id: q.id, name: q.name, now: r[i], year: num(r[i - YR]) ? r[i - YR] : null, usual: u, broken: u != null && Math.abs(u) >= STRONG && r[i] * u <= 0, r: r };
    }).filter(Boolean).sort(function (a, b) { return (b.id === "spx") - (a.id === "spx") || Math.abs(b.now) - Math.abs(a.now); });
  }

  /* ---- how a chart takes a fall of the S&P 500, the same rules as scripts/khalid_ind/tools.py (pull, guess) */
  function mid(a) { var b = a.slice().sort(function (x, y) { return x - y; }), n = b.length; return n ? (b[(n - 1) >> 1] + b[n >> 1]) / 2 : null; }
  function pull(a, s) {                              // five-day moves against the index's over the last year; a, s: closes on the same days, newest last
    var x = [], y = [], n = s.length, i, mx = 0, my = 0, xy = 0, xx = 0;
    for (i = Math.max(5, n - 252); i < n; i++) if (num(a[i]) && num(a[i - 5]) && a[i] > 0 && a[i - 5] > 0) { x.push(Math.log(s[i] / s[i - 5])); y.push(Math.log(a[i] / a[i - 5])); }
    if (n < 257 || x.length < 252 * .8) return null;
    for (i = 0; i < x.length; i++) { mx += x[i]; my += y[i]; } mx /= x.length; my /= x.length;
    for (i = 0; i < x.length; i++) { xy += (x[i] - mx) * (y[i] - my); xx += (x[i] - mx) * (x[i] - mx); }
    return xx ? xy / xx : null;
  }
  function hit(times, fall) { return (Math.exp(times * Math.log(1 - fall / 100)) - 1) * 100; }
  /* bars: daily [{time, close}]; doc: falls.json -> {rows (newest first): own change, times the S&P's, days back to its own level}, past, pull, times} */
  function taking(bars, doc) {
    var day = bars.map(function (b) { return Math.floor(b.time / 86400); });
    function at(d) { var lo = 0, hi = day.length; while (lo < hi) { var m = (lo + hi) >> 1; if (day[m] <= d) lo = m + 1; else hi = m; } return lo && d - day[lo - 1] <= 8 && bars[lo - 1].close > 0 ? lo - 1 : -1; }
    var rows = doc.falls.map(function (f) {
      var a = at(f.top), b = at(f.low), r = { top: f.top, low: f.low, spx: f.fall, open: f.back == null, spxback: f.back == null ? null : f.back - f.low, own: null, times: null, back: null };
      if (a < 0 || b <= a) return r;
      r.own = (bars[b].close / bars[a].close - 1) * 100; r.times = Math.log(bars[b].close / bars[a].close) / Math.log(1 + f.fall / 100);
      for (var i = b; i < bars.length; i++) if (bars[i].close >= bars[a].close) { r.back = day[i] - f.low; break; }
      return r;
    }).reverse();
    var past = rows.filter(function (r) { return !r.open && num(r.times); }).map(function (r) { return r.times; });
    var p = pull(doc.spx.map(function (z) { var i = at(z[0]); return i < 0 ? null : bars[i].close; }), doc.spx.map(function (z) { return z[1]; }));
    return { rows: rows, past: past, mid: mid(past), pull: p, times: past.length >= 2 && num(p) ? (mid(past) + p) / 2 : null };
  }

  var api = { pull: pull, hit: hit, taking: taking, version: VERSION, ranks: ranks, outcome: outcome, score: score, alike: alike, compare: compare, link: link, movers: movers };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  if (!W || !D) return;
  W.JHKhalidTools = api;

  /* ---------------------------------------------------------------- shading */
  var on = ""; try { on = W.localStorage.getItem(KEY) || ""; } catch (e) {}
  var S = { chart: null, series: null, bars: null, id: "" }, LAST = "";
  function KI() { return W.JHKhalidInd; }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function view() { try { return W.jhGetView ? W.jhGetView() : {}; } catch (e) { return {}; } }
  var FELL = { id: "~falls", name: "S&P 500 falls of 10% or more", kind: "danger" }, FD = null;
  function getFalls() { return FD ? Promise.resolve(FD) : W.fetch("/data/khalid-indicators/falls.json", { cache: "no-store" }).then(function (r) { if (!r.ok) throw 0; return r.json(); }).then(function (d) { FD = d; return d; }); }
  function itemOf(id) { return id === FELL.id ? FELL : id && KI() && KI().item ? KI().item(id) : null; }
  function readings(id, bars) {
    if (id === FELL.id) return getFalls().then(function (d) { return bars.map(function (b) { var t = Math.floor(b.time / 86400); return d.falls.some(function (f) { return t > f.top && t <= f.low; }) ? 100 : 0; }); });
    return KI().file(id).then(function (f) { var m = KI().mapBars(bars, f.t); return m.map(function (j) { return j >= 0 && num(f.v[j]) ? f.v[j] : null; }); });
  }
  function wipe() { if (S.series && S.chart) { try { S.chart.removeSeries(S.series); } catch (e) {} } S = { chart: null, series: null, bars: null, id: "" }; }
  function chip(i) {
    var c = D.getElementById("jhkt-chip"); if (!i) { if (c) c.remove(); return; }
    if (!c) { c = D.createElement("div"); c.id = "jhkt-chip"; D.body.appendChild(c); c.addEventListener("click", function (e) { e.stopPropagation(); if (e.target.closest("[data-x]")) shade(""); else if (on === FELL.id) takes(); else KI().card(on); }); }
    var red = i.kind === "danger", h = "<i style='background:" + (red ? "#ef5350" : "#26a69a") + "'></i><span>" + esc(i.name) + (i === FELL ? "" : " at 80 or more") + "</span><button type=button data-x aria-label='Stop shading'>×</button>";
    if (c.innerHTML !== h) c.innerHTML = h;
    var el = D.getElementById("chart"), r = el ? el.getBoundingClientRect() : { left: 0, top: 80, height: 400 };
    c.style.left = Math.max(6, r.left + 8) + "px"; c.style.top = Math.max(60, r.top + r.height - 66) + "px";
  }
  function paintShade() {
    var ch = W.jhDeskChart, B = W.lastBars || [], i = itemOf(on);
    if (!on) { if (S.series) wipe(); chip(null); return; }
    if (!i || !ch || B.length < 2) return;
    chip(i);
    if (S.chart === ch && S.bars === B && S.id === on) return;
    var bars = B, id = on; wipe(); S = { chart: ch, series: null, bars: bars, id: id };
    readings(id, bars).then(function (g) {
      if (S.bars !== bars || S.id !== id || W.jhDeskChart !== ch) return;
      var col = i.kind === "danger" ? "rgba(239,83,80,.20)" : "rgba(38,166,154,.22)";
      try {
        var s = ch.addHistogramSeries({ priceScaleId: "jhkshade", lastValueVisible: false, priceLineVisible: false, base: 0, autoscaleInfoProvider: function () { return { priceRange: { minValue: 0, maxValue: 1 } }; } });
        s.priceScale().applyOptions({ visible: false, scaleMargins: { top: 0, bottom: 0 } });
        s.setData(bars.map(function (b, k) { return num(g[k]) && g[k] >= HIGH ? { time: b.time, value: 1, color: col } : { time: b.time }; }));
        S.series = s; S.n = g.filter(function (v) { return num(v) && v >= HIGH; }).length;
      } catch (e) {}
    }, function () { S = { chart: null, series: null, bars: null, id: "" }; });
  }
  function shade(id) { on = id || ""; if (id && id !== FELL.id) LAST = id; try { W.localStorage.setItem(KEY, on); } catch (e) {} paintShade(); if (W.jhKhalid) W.jhKhalid.paint(); var b = D.querySelector("#khi-card [data-shade]"); if (b) b.textContent = on === b.getAttribute("data-shade") ? "Stop shading the chart" : "Shade the chart with it"; }

  /* the part of an indicator's card that belongs to the symbol on the chart */
  function here(i, box) {
    var v = view(), B = W.lastBars || [], daily = v.tf === "1d", c = (i.claims || [])[0];
    box.innerHTML = "<h5>On this chart</h5><button type=button class=jhkt-b data-shade='" + esc(i.id) + "'>" + (on === i.id ? "Stop shading the chart" : "Shade the chart with it") + "</button><div class=khi-ver data-here>" + (daily ? "Testing it on " + esc(v.symbol) + "…" : "Switch the chart to daily bars to see how " + esc(v.symbol || "this symbol") + " did after its high readings.") + "</div>";
    box.querySelector("button").onclick = function (e) { e.stopPropagation(); shade(on === i.id ? "" : i.id); };
    if (!daily || !c || B.length < 300) return;
    readings(i.id, B).then(function (g) {
      setTimeout(function () {
        var bars = B.filter(function (b) { return b && num(b.close) && b.close > 0; }), gg = B === bars ? g : g.filter(function (_, k) { return B[k] && num(B[k].close) && B[k].close > 0; });
        var r = score(bars, gg, c), fall = c.what.indexOf("fall") === 0, span = { 63: "3 months", 126: "6 months", 252: "12 months" }[c.n], q = function (x) { return x == null ? "–" : (fall ? "" : x > 0 ? "+" : "") + x.toFixed(1) + "%"; };
        var h = "<b>" + KI().SAY[r.verdict][0] + " on " + esc(v.symbol) + ".</b> " + (fall ? "How often it fell " + c.what.slice(4) + "% or more within " + span : "Its return over the next " + span) + ":<table><tr><th></th><th>After high</th><th>Usual</th><th>Right order</th></tr>" +
          [["1996 to 2010", r.early], ["2011 to today", r.late]].map(function (z) { return "<tr><td>" + z[0] + "</td>" + (z[1] ? "<td>" + q(z[1].high) + "</td><td>" + q(z[1].usual) + "</td><td>" + Math.round(z[1].order) + " of 100</td>" : "<td colspan=3>too little data</td>") + "</tr>"; }).join("") + "</table><div class=khi-note>Worked out here for this symbol. Try many symbols and a few will pass by luck.</div>";
        var el = box.querySelector("[data-here]"); if (el) { el.innerHTML = h; el.setAttribute("data-done", r.verdict); }
      }, 30);
    }, function () { var el = box.querySelector("[data-here]"); if (el) el.textContent = "Its history could not be read, try again in a minute."; });
  }

  /* ---------------------------------------------------------------- then and now */
  var TOPS = null, HUE = { "1998": "#a78bfa", "2000": "#fb923c", "2007": "#ef4444", "2018": "#64748b", "2020": "#facc15", "2022": "#38bdf8", "2025": "#34d399" };
  var OFF = {};
  function closeThen() { var p = D.getElementById("jhkt-then"); if (p) p.remove(); }
  function daily() { var v = view(), B = W.lastBars || []; return v.tf === "1d" && B.length >= 504 ? { name: v.symbol, px: B.filter(function (b) { return b && num(b.close) && b.close > 0; }).map(function (b) { return b.close; }) } : null; }
  function then() {
    css(); closeThen();
    var p = D.createElement("div"); p.id = "jhkt-then"; p.setAttribute("role", "dialog"); p.setAttribute("aria-label", "Then and now");
    p.innerHTML = "<div class=khi-top><b>Then and now</b><button type=button class=khi-x aria-label=Close>×</button></div><div class=jhkt-body>Loading the past tops…</div>";
    D.body.appendChild(p); p.addEventListener("click", function (e) { e.stopPropagation(); if (e.target.classList.contains("khi-x")) closeThen(); });
    var got = TOPS ? Promise.resolve(TOPS) : W.fetch("/data/khalid-indicators/tops.json", { cache: "no-store" }).then(function (r) { if (!r.ok) throw 0; return r.json(); });
    got.then(function (t) { TOPS = t; drawThen(p); }, function () { p.querySelector(".jhkt-body").textContent = "The past tops could not be read, try again in a minute."; });
  }
  function drawThen(p) {
    var cur = daily(), own = !!cur && !/^\^?(GSPC|SPX|SPY)$/.test(cur.name || ""), body = p.querySelector(".jhkt-body");
    if (!cur) cur = { name: "the S&P 500", px: TOPS.now };
    var c = compare(cur.px, TOPS.tops); if (!c) { cur = { name: "the S&P 500", px: TOPS.now }; own = false; c = compare(cur.px, TOPS.tops); }
    var nm = own ? cur.name : "the S&P 500", best = c.rows[0], g = KI() && KI().item ? KI().item("pastop") : null;
    body.innerHTML = "<p>" + esc(nm.charAt(0).toUpperCase() + nm.slice(1)) + (c.since ? " is " + c.since + " trading days past its high of the last year" : " is at its high of the last year") + ". Its path looks most like the S&P 500 around the top of <b>" + best.id + "</b> (" + Math.round(best.r * 100) + " of 100 alike).</p><canvas></canvas><div class=jhkt-l></div><div class=khi-note>Each line is the S&P 500 from a year before a top to a year after it, in percent of the top. The white line is " + esc(nm) + " now, laid on its own high.</div>" +
      (g ? "<h5>Does looking alike mean anything?</h5><div class=khi-ver><b>" + KI().SAY[g.verdict][0] + ".</b> " + KI().SAY[g.verdict][1] + " The S&P 500 now reads " + Math.round(g.today.v) + " of 100. <button type=button class=jhkt-b data-khi=pastop>See its record</button></div>" : "");
    var L = body.querySelector(".jhkt-l");
    L.innerHTML = c.rows.map(function (r) { return "<button type=button data-t='" + r.id + "' class='" + (OFF[r.id] ? "off" : "") + "'><i style='background:" + (HUE[r.id] || "#999") + "'></i>" + r.id + "<em>" + (r.r == null ? "–" : Math.round(r.r * 100)) + "</em></button>"; }).join("");
    L.onclick = function (e) { var b = e.target.closest("[data-t]"); if (!b) return; var t = b.getAttribute("data-t"); OFF[t] = !OFF[t]; b.classList.toggle("off", !!OFF[t]); plot(); };
    var cv = body.querySelector("canvas");
    function plot() {
      var w = body.clientWidth, h = Math.min(340, Math.max(220, w * .5)), k = W.devicePixelRatio || 1, x = cv.getContext("2d"), l = 38, r = 34, t = 8, b = 20, lo = 100, hi = 104;
      cv.width = w * k; cv.height = h * k; cv.style.width = w + "px"; cv.style.height = h + "px"; x.scale(k, k);
      var show = TOPS.tops.filter(function (q) { return !OFF[q.id]; });
      show.forEach(function (q) { q.v.forEach(function (v) { if (num(v)) { lo = Math.min(lo, v); hi = Math.max(hi, v); } }); }); c.now.forEach(function (v) { lo = Math.min(lo, v); });
      var X = function (d) { return l + (d + 252) / 504 * (w - l - r); }, Y = function (v) { return t + (Math.log(hi) - Math.log(v)) / (Math.log(hi) - Math.log(lo)) * (h - t - b); };
      x.clearRect(0, 0, w, h); x.font = "10px system-ui"; x.strokeStyle = "rgba(134,139,153,.25)"; x.fillStyle = "#868b99";
      [50, 60, 70, 80, 90, 100].forEach(function (v) { if (v < lo) return; x.beginPath(); x.moveTo(l, Y(v)); x.lineTo(w - r, Y(v)); x.stroke(); x.fillText((v === 100 ? "top" : v - 100 + "%"), 4, Y(v) + 3); });
      [[-252, "a year before"], [0, "the top"], [252, "a year after"]].forEach(function (z) { x.beginPath(); x.moveTo(X(z[0]), t); x.lineTo(X(z[0]), h - b); x.stroke(); var m = x.measureText(z[1]).width; x.fillText(z[1], Math.min(w - m - 2, Math.max(l, X(z[0]) - m / 2)), h - 6); });
      function line(v, from, col, wd) { x.strokeStyle = col; x.lineWidth = wd; x.beginPath(); var st = false; v.forEach(function (y, i) { if (!num(y)) return; if (st) x.lineTo(X(from + i), Y(y)); else { x.moveTo(X(from + i), Y(y)); st = true; } }); x.stroke(); }
      var ends = [];
      show.forEach(function (q) { line(q.v, -252, HUE[q.id] || "#999", q.id === best.id ? 2 : 1); var e = q.v.length - 1; while (e > 0 && !num(q.v[e])) e--; ends.push({ id: q.id, x: X(e - 252) + 4, y: Y(q.v[e]) + 3 }); });
      ends.sort(function (a, b) { return a.y - b.y; }).forEach(function (q, i) { if (i && ends[i - 1].x === q.x) q.y = Math.max(q.y, ends[i - 1].y + 11); });      // two ends at one height stay readable
      if (ends.length) for (var z = ends.length - 1, cap = h - b; z >= 0; z--) { ends[z].y = Math.min(ends[z].y, cap); cap = ends[z].y - 11; }
      ends.forEach(function (q) { x.fillStyle = HUE[q.id] || "#999"; x.fillText(q.id, q.x, q.y); });
      line(c.now, c.since - 252, "#000", 5); line(c.now, c.since - 252, getComputedStyle(p).color, 2.4);
      var li = c.now.length - 1; x.fillStyle = getComputedStyle(p).color; x.beginPath(); x.arc(X(c.since), Y(c.now[li]), 3.5, 0, 7); x.fill();
      cv.setAttribute("data-lines", String(show.length + 1));
    }
    plot();
  }
  /* ---------------------------------------------------------------- your levels */
  var LV = null, LKEY = "jh-khalid-levels", lines = false, LS = { chart: null, bars: null, s: [] };
  try { lines = W.localStorage.getItem(LKEY) === "1"; } catch (e) {}
  var OPEN = { VIX: "^VIX", US10Y: "FRED:DGS10", T10Y2Y: "FRED:T10Y2Y", DFII10: "FRED:DFII10", CPIAUCSL: "FRED:CPIAUCSL", SAHMREALTIME: "FRED:SAHMREALTIME", "CL=F": "FRED:DCOILWTICO", DXY: "DXY", "JPY=X": "FRED:DEXJPUS" };
  var SAME = { VIX: /^(\^|CBOE:|TVC:)?VIX$|VIXCLS$/, US10Y: /US10Y$|DGS10$|\^TNX$/, T10Y2Y: /T10Y2Y$|US10Y2Y$/, DFII10: /DFII10$/, SAHMREALTIME: /SAHM/, "CL=F": /^CL(=F|1!)$|USOIL$|WTI$|DCOILWTICO$/, DXY: /(^|:)DXY$|DX-Y\.NYB$|DX=F$/, "JPY=X": /^(JPY=X|USDJPY(=X)?)$|:USDJPY$|DEXJPUS$/ };
  function getLevels() { return LV ? Promise.resolve(LV) : W.fetch("/data/khalid-indicators/levels.json", { cache: "no-store" }).then(function (r) { if (!r.ok) throw 0; return r.json(); }).then(function (d) { LV = d; return d; }); }
  function sg(x, d) { return (x > 0 ? "+" : "") + x.toFixed(d == null ? 1 : d) + "%"; }
  function strip(r, usual) {                         // each time it was passed: what the S&P 500 did in the next six months
    var X = function (v) { return 4 + (Math.max(-45, Math.min(45, v)) + 45) / 90 * 192; };
    return "<svg viewBox='0 0 200 22' width=200 height=22 role=img aria-label='The S&P 500 six months after each time'><line x1=4 x2=196 y1=11 y2=11 stroke='rgba(134,139,153,.4)'/><line x1=" + X(0) + " x2=" + X(0) + " y1=3 y2=19 stroke='#868b99'/><line x1=" + X(usual).toFixed(1) + " x2=" + X(usual).toFixed(1) + " y1=3 y2=19 stroke='#f0b429' stroke-dasharray='2 2'/>" +
      r.marks.map(function (m) { return num(m[1]) ? "<circle cx=" + X(m[1]).toFixed(1) + " cy=11 r=3.6 fill='" + (m[1] >= 0 ? "#26a69a" : "#ef5350") + "' fill-opacity=.75><title>" + new Date(m[0] * 864e5).toLocaleDateString("en-US", { month: "short", year: "numeric", timeZone: "UTC" }) + ": " + sg(m[1]) + "</title></circle>" : ""; }).join("") + "</svg>";
  }
  function levels() {
    css(); closeThen();
    var p = D.createElement("div"); p.id = "jhkt-then"; p.className = "lv"; p.setAttribute("role", "dialog"); p.setAttribute("aria-label", "Your levels");
    p.innerHTML = "<div class=khi-top><b>Your levels</b><button type=button class=khi-x aria-label=Close>×</button></div><div class=jhkt-body>Loading…</div>";
    D.body.appendChild(p);
    p.addEventListener("click", function (e) {
      e.stopPropagation(); if (e.target.classList.contains("khi-x")) return closeThen();
      var o = e.target.closest("[data-open]"); if (o && W.jhGoSymbol) { closeThen(); W.jhGoSymbol(o.getAttribute("data-open"), "chart"); return; }
      if (e.target.closest("[data-lines]")) { lines = !lines; try { W.localStorage.setItem(LKEY, lines ? "1" : ""); } catch (x) {} paintLines(); drawLevels(p); }
    });
    getLevels().then(function () { drawLevels(p); }, function () { p.querySelector(".jhkt-body").textContent = "Your levels could not be read, try again in a minute."; });
  }
  function drawLevels(p) {
    var ord = { edge: 0, held: 1, hint: 2, short: 3, none: 4 }, u = LV.usual, SAY = KI().SAY, on = LV.rows.filter(function (r) { return r.on; }).length;
    var rows = LV.rows.slice().sort(function (a, b) { return ord[a.verdict] - ord[b.verdict] || b.on - a.on; });
    function rec(r) {
      var fall = /falls/.test(r.ask), q = function (z) { return !z || z.high == null ? "too little data" : fall ? Math.round(z.high) + "%, usual " + Math.round(z.usual) + "%" : sg(z.high) + ", usual " + sg(z.usual); };
      return (fall ? "A 10% fall within 6 months" : "Its next 6 months") + "<br><i>1996 to 2010</i> " + q(r.early) + "<br><i>since 2011</i> " + q(r.late);
    }
    p.querySelector(".jhkt-body").innerHTML = "<p>" + on + " of the " + rows.length + " levels your notes come back to are passed today. Each was tested on what the S&P 500 did next.</p><button type=button class=jhkt-b data-lines>" + (lines ? "Stop drawing them on their charts" : "Draw them on their charts") + "</button>" +
      "<div class=jhkt-t><table><tr><th>Level</th><th>The S&P 500 while past it</th><th>Six months after each time</th></tr><tr><td><b>S&P 500, any day</b></td><td>" + sg(u.up) + " in 6 months, a 10% fall " + Math.round(u.fall) + "% of the time</td><td><small>zero is gray, usual is yellow</small></td></tr>" +
      rows.map(function (r) {
        return "<tr data-lv='" + r.id + "'><td><button type=button data-open='" + esc(OPEN[r.sym] || r.sym) + "' title='Open its chart'>" + esc(r.name) + " " + (r.side > 0 ? "above " : "below ") + r.level + "</button><div>now " + r.now + (num(r.year) ? ", a year ago " + r.year : "") + "</div><em class='" + (r.on ? "on" : "") + "'>" + (r.on ? "passed" : "not passed") + (r.since ? " since " + new Date(r.since * 864e5).toLocaleDateString("en-US", { month: "short", year: "numeric", timeZone: "UTC" }) : "") + "</em></td><td><b class='v-" + r.verdict + "'>" + SAY[r.verdict][0] + "</b><br>" + rec(r) + "</td><td>" + strip(r, u.up) + "<div><small>" + r.times + (r.times === 1 ? " time" : " times") + " since 1996</small></div></td></tr>";
      }).join("") + "</table></div><div class=khi-note>A new time counts only after three quiet months. Data as of " + esc(LV.as_of) + ".</div>";
  }
  /* ---------------------------------------------------------------- what it moves with */
  var MV = null;
  function moves() {
    css(); closeThen();
    var p = D.createElement("div"); p.id = "jhkt-then"; p.className = "mv"; p.setAttribute("role", "dialog"); p.setAttribute("aria-label", "What it moves with");
    p.innerHTML = "<div class=khi-top><b>What it moves with</b><button type=button class=khi-x aria-label=Close>×</button></div><div class=jhkt-body>Working it out…</div>";
    D.body.appendChild(p); p.addEventListener("click", function (e) { e.stopPropagation(); if (e.target.classList.contains("khi-x")) closeThen(); });
    (MV ? Promise.resolve(MV) : W.fetch("/data/khalid-indicators/links.json", { cache: "no-store" }).then(function (r) { if (!r.ok) throw 0; return r.json(); })).then(function (d) { MV = d; setTimeout(function () { drawMoves(p); }, 20); }, function () { p.querySelector(".jhkt-body").textContent = "The readings could not be read, try again in a minute."; });
  }
  function two(x) { return num(x) ? (x > 0 ? "+" : x < 0 ? "\u2212" : "") + Math.abs(x).toFixed(2) : "–"; }
  function drawMoves(p) {
    var v = view(), B = (W.lastBars || []).filter(function (b) { return b && num(b.close); }), body = p.querySelector(".jhkt-body"), nm = esc(v.symbol || "this symbol");
    if (v.tf !== "1d") { body.innerHTML = "<p>Switch the chart to daily bars to see what " + nm + " moves with.</p>"; return; }
    var rows = B.length >= 300 ? movers(B, MV) : [];
    if (!rows.length) { body.innerHTML = "<p>" + nm + " needs at least a year of daily prices for this.</p>"; return; }
    var by = rows.slice().sort(function (a, b) { return b.now - a.now; }), hi = by[0], lo = by[by.length - 1], br = rows.filter(function (r) { return r.broken; });
    var say = (hi.now >= STRONG ? "Over the last year " + nm + " moved most closely with " + low(hi.name) + " (" + two(hi.now) + ")" : "Over the last year " + nm + " moved closely with none of them") + (lo.now <= -STRONG ? (hi.now >= STRONG ? " and " : ", and ") + "most against " + low(lo.name) + " (" + two(lo.now) + ")" : "") + ".";
    var S = MV.score, pc = function (a, b) { return b ? Math.round(a / b * 100) : null; }, sm = [pc(S.early.same, S.early.n), pc(S.late.same, S.late.n)], bk = [pc(S.early.back, S.early.broke), pc(S.late.back, S.late.broke)];
    var X = function (x) { return 4 + (x + 1) / 2 * 152; };
    body.innerHTML = "<p>" + say + (br.length ? " <b class=v-hint>" + (br.length === 1 ? "One link has broken: " : br.length + " links have broken: ") + "</b>" + br.map(function (r) { return low(r.name) + " was " + two(r.usual) + " and is " + two(r.now); }).join(", ") + "." : "") + "</p>" +
      "<div class=jhkt-t><table><tr><th>What your notes tie markets to</th><th>Last year</th><th>Every year since " + first(rows) + "</th></tr>" + rows.map(function (r) {
        var c = r.now >= 0 ? "#26a69a" : "#ef5350";
        return "<tr data-mv='" + r.id + "'><td><b>" + esc(r.name) + "</b>" + (r.broken ? " <em class=on>broken</em>" : "") + "<div><i>usual " + two(r.usual) + ", a year ago " + two(r.year) + "</i></div></td><td><svg viewBox='0 0 160 16' width=160 height=16 role=img aria-label='" + two(r.now) + "'><line x1=4 x2=156 y1=8 y2=8 stroke='rgba(134,139,153,.35)'/><rect x=" + Math.min(X(0), X(r.now)).toFixed(1) + " y=3 width=" + Math.max(1, Math.abs(X(r.now) - X(0))).toFixed(1) + " height=10 rx=1.5 fill='" + c + "'/><line x1=80 x2=80 y1=1 y2=15 stroke='#868b99'/>" + (num(r.usual) ? "<line x1=" + X(r.usual).toFixed(1) + " x2=" + X(r.usual).toFixed(1) + " y1=0 y2=16 stroke='#f0b429' stroke-width=2 />" : "") + "</svg><b>" + two(r.now) + "</b></td><td>" + spark(r.r, rows.from) + "</td></tr>";
      }).join("") + "</table></div><div class=khi-note>Weekly moves over a year: +1 always together, \u22121 always opposite, 0 no link. The yellow mark is the usual, the average of the five years before. As of " + esc(MV.as_of) + ".</div>" +
      "<h5>Does a link last?</h5><div class=khi-ver><b class=v-held>" + KI().SAY.held[0] + ".</b> Asked of " + MV.markets + " markets: a link of 0.3 or more kept its direction the next year " + sm[0] + " times in 100 before 2011 and " + sm[1] + " since. A broken one was back the usual way a year later " + bk[0] + " and " + bk[1] + " times in 100. It says what moves together, not what moves first.</div>";
    p.setAttribute("data-rows", String(rows.length));
  }
  function low(s) { return /^The (S&P|VIX)/.test(s) ? "the" + esc(s.slice(3)) : /^(Fed|Bitcoin)/.test(s) ? esc(s) : esc(s.charAt(0).toLowerCase() + s.slice(1)); }
  function first(rows) {                             // the first week any of them has a link: the left end of every small picture
    var a = MV.weeks.length; rows.forEach(function (r) { for (var i = 0; i < a; i++) if (num(r.r[i])) { a = i; break; } }); rows.from = a;
    return new Date(MV.weeks[a] * 864e5).getUTCFullYear();
  }
  function spark(r, a) {
    var n = r.length - 1, d = "", pen = false; if (n <= a) return "";
    for (var i = a; i <= n; i += (n - i > 6 ? 3 : 1)) { if (!num(r[i])) { pen = false; continue; } d += (pen ? "L" : "M") + (2 + (i - a) / (n - a) * 236).toFixed(1) + " " + (18 - r[i] * 16).toFixed(1); pen = true; }
    return "<svg viewBox='0 0 240 36' width=240 height=36 role=img aria-label='Its link every year'><line x1=2 x2=238 y1=18 y2=18 stroke='rgba(134,139,153,.5)'/><path d='" + d + "' fill=none stroke='#4f8ff7' stroke-width=1.5 /></svg>";
  }
  /* ---------------------------------------------------------------- how it takes a fall */
  function takes() {
    css(); closeThen();
    var p = D.createElement("div"); p.id = "jhkt-then"; p.className = "mv tk"; p.setAttribute("role", "dialog"); p.setAttribute("aria-label", "How it takes a fall");
    p.innerHTML = "<div class=khi-top><b>How it takes a fall</b><button type=button class=khi-x aria-label=Close>×</button></div><div class=jhkt-body>Working it out…</div>";
    D.body.appendChild(p); p.addEventListener("click", function (e) { e.stopPropagation(); if (e.target.classList.contains("khi-x")) return closeThen(); if (e.target.closest("[data-mark]")) { shade(on === FELL.id ? "" : FELL.id); drawTakes(p); } });
    getFalls().then(function () { setTimeout(function () { drawTakes(p); }, 20); }, function () { p.querySelector(".jhkt-body").textContent = "The past falls could not be read, try again in a minute."; });
  }
  function mon(d) { return new Date(d * 864e5).toLocaleDateString("en-US", { month: "short", year: "numeric", timeZone: "UTC" }); }
  function long(d) { return d == null ? "not yet" : d < 45 ? Math.max(1, d) + (d > 1 ? " days" : " day") : d < 700 ? Math.round(d / 30.4) + " months" : (d / 365.25).toFixed(1) + " years"; }
  function pct0(x) { return (x > .5 ? "+" : x < -.5 ? "\u2212" : "") + Math.abs(Math.round(x)) + "%"; }
  function drawTakes(p) {
    var v = view(), B = (W.lastBars || []).filter(function (b) { return b && num(b.close) && b.close > 0; }), body = p.querySelector(".jhkt-body"), nm = esc(v.symbol || "this symbol"), self = /^\^?(GSPC|SPX|SPY|VOO|IVV)$/.test(v.symbol || "");
    if (v.tf !== "1d") { body.innerHTML = "<p>Switch the chart to daily bars to see how " + nm + " takes a fall of the S&P 500.</p>"; return; }
    var r = taking(B, FD), rows = r.rows.filter(function (z) { return num(z.own); }), t = self ? null : r.times, last = r.rows[0], g = itemOf("braindanger");
    if (!rows.length) { body.innerHTML = "<p>" + nm + " has no daily prices from any S&P 500 fall of 10% or more.</p>"; return; }
    var worse = rows.filter(function (z) { return z.times > 1; }).length, x = function (z) { return Math.abs(z).toFixed(1); };
    var say = self ? "The S&P 500 has fallen 10% or more " + r.rows.length + " times since 1990." : !num(t) ? nm + " needs two past falls and a year of daily prices before a guess is fair." :
      t <= .05 ? "If the S&P 500 falls, " + nm + " should hold or rise, going by its past falls and its last year." :
      Math.abs(t - 1) < .1 ? "If the S&P 500 falls, " + nm + " should fall about as far." : "If the S&P 500 falls, " + nm + " should fall about " + x(t) + " times as far.";
    var Z = function (q) { return 2 + (Math.max(-100, Math.min(60, q)) + 100) / 160 * 236; }, bar = function (q, y, c) { return "<rect x=" + Math.min(Z(0), Z(q)).toFixed(1) + " y=" + y + " width=" + Math.max(1, Math.abs(Z(q) - Z(0))).toFixed(1) + " height=7 rx=1.5 fill='" + c + "'/>"; };
    var S = FD.score, w = FD.wide || {}, pc = function (a, b) { return b ? Math.round(a / b * 100) : null; }, two2 = function (q) { return pc(q.less, q.light) + " (usual " + pc(q.allless, q.all) + ")"; };
    body.innerHTML = "<p data-times='" + (num(t) ? t.toFixed(2) : "") + "'>" + say + (last && last.open ? " The fall that began in " + mon(last.top) + " is still open: " + Math.abs(last.spx).toFixed(1) + "% at its low, now " + Math.abs(FD.off).toFixed(1) + "% under the high." : "") + (g && g.today ? " Your danger gauge reads " + Math.round(g.today.v) + " of 100." : "") + "</p>" +
      (num(t) ? "<div class=tk-if>" + [10, 20, 35].map(function (f) { return "<div><i>S&P 500 \u2212" + f + "%</i><b>" + pct0(hit(t, f)) + "</b></div>"; }).join("") + "</div>" : "") +
      "<button type=button class=jhkt-b data-mark>" + (on === FELL.id ? "Stop marking the falls on the chart" : "Mark the falls on the chart") + "</button>" +
      "<div class=jhkt-t><table><tr><th>S&P 500 fall</th><th>From its top to its low</th><th>Back to where it was, after the low</th></tr>" + r.rows.map(function (z) {
        return "<tr data-tk='" + z.top + "'><td><b>" + mon(z.top) + "</b>" + (z.open ? " <em class=on>open</em>" : "") + "<div><i>" + long(z.low - z.top) + " down</i></div></td><td><svg viewBox='0 0 240 22' width=240 height=22 role=img aria-label='S&P 500 " + pct0(z.spx) + (self || !num(z.own) ? "" : ", " + nm + " " + pct0(z.own)) + "'>" + (self ? bar(z.spx, 7, "#ef5350") : bar(z.spx, 2, "#868b99") + (num(z.own) ? bar(z.own, 12, z.own < 0 ? "#ef5350" : "#26a69a") : "")) + "<line x1=" + Z(0).toFixed(1) + " x2=" + Z(0).toFixed(1) + " y1=0 y2=22 stroke='#868b99'/></svg><div><i>S&P 500 " + pct0(z.spx) + "</i>" + (self ? "" : num(z.own) ? " <b>" + nm + " " + pct0(z.own) + "</b>" : " <i>no prices yet</i>") + "</div></td><td><i>S&P 500 " + long(z.spxback) + "</i>" + (self || !num(z.own) ? "" : "<br><b>" + (z.own >= 0 ? "never under" : long(z.back)) + "</b>") + "</td></tr>";
      }).join("") + "</table></div>" + (self ? "" : "<div class=khi-note>It fell harder than the S&P 500 in " + worse + " of " + rows.length + ". Past falls: " + (num(r.mid) ? r.mid.toFixed(1) : "–") + " times the S&P 500's in the middle case; last year: " + (num(r.pull) ? r.pull.toFixed(1) : "–") + ". The guess is halfway between. As of " + esc(FD.as_of) + ".</div>") +
      "<h5>Can you go by it?</h5><div class=khi-ver><b class=v-held>" + KI().SAY.held[0] + ".</b> What should fall lightly did fall less than the S&P 500:<ul><li><b>" + FD.markets + " markets:</b> " + two2(S.early) + " times in 100 from 1996 to 2010, " + two2(S.late) + " since.</li>" +
      (w.stocks ? "<li><b>US stocks:</b> " + two2(w.stocks.early) + " and " + two2(w.stocks.late) + ".</li>" : "") + (w.funds ? "<li><b>US funds:</b> " + two2(w.funds.late) + " since 2011.</li>" : "") + "</ul>" +
      (w.stocks ? "How far is a rough guess: for a stock it missed by about " + Math.round(w.stocks.late.miss) + " points, hardly better than guessing the S&P 500's own fall. " : "") + "It doesn't say when a fall comes.</div>";
    p.setAttribute("data-rows", String(rows.length));
  }
  function paintLines() {
    var ch = W.jhDeskChart, B = W.lastBars || [], sym = String(view().symbol || "").toUpperCase();
    function off() { LS.s.forEach(function (x) { try { LS.chart.removeSeries(x); } catch (e) {} }); LS = { chart: null, bars: null, s: [] }; }
    if (!lines) { if (LS.s.length) off(); LS = { chart: null, bars: null, s: [] }; return; }
    if (!ch || B.length < 2 || (LS.chart === ch && LS.bars === B)) return;
    off(); LS = { chart: ch, bars: B, s: [] };
    getLevels().then(function (d) {
      if (LS.bars !== B || !lines) return;
      d.rows.filter(function (r) { return SAME[r.sym] && SAME[r.sym].test(sym); }).forEach(function (r) {
        try {
          var s = ch.addLineSeries({ color: "#f0b429", lineWidth: 1, lineStyle: 2, title: "your level", priceLineVisible: false, lastValueVisible: true, crosshairMarkerVisible: false, autoscaleInfoProvider: function () { return null; } });
          s.setData([{ time: B[0].time, value: r.level }, { time: B[B.length - 1].time, value: r.level }]); LS.s.push(s);
        } catch (e) {}
      });
    }, function () { LS = { chart: null, bars: null, s: [] }; });
  }
  function css() {
    if (D.getElementById("jhkt2-css")) return; var s = D.createElement("style"); s.id = "jhkt2-css";
    s.textContent = "#jhkt-then .tk-if{display:flex;gap:8px;flex-wrap:wrap;margin:8px 0}#jhkt-then .tk-if div{flex:1 1 90px;border:1px solid var(--line,#2a2e39);border-radius:6px;padding:7px 10px}#jhkt-then .tk-if i{display:block;font-style:normal;font-size:11px;color:#868b99}#jhkt-then .tk-if b{font-size:18px;font-variant-numeric:tabular-nums}#jhkt-then .khi-ver ul{margin:4px 0;padding-left:18px}#jhkt-then .jhkt-t{overflow-x:auto}#jhkt-then table{border-collapse:collapse;width:100%;margin-top:4px}#jhkt-then th{text-align:left;font-size:11px;font-weight:500;color:#868b99;padding:4px 8px 4px 0}#jhkt-then td{vertical-align:top;border-top:1px solid var(--line,#2a2e39);padding:7px 8px 7px 0;font-variant-numeric:tabular-nums}#jhkt-then td button{background:none;border:0;color:inherit;font:600 13px/1.3 inherit;font-weight:600;padding:0;cursor:pointer;text-align:left;text-decoration:underline;text-decoration-color:#868b99;text-underline-offset:3px}#jhkt-then td i{font-style:normal;color:#868b99}#jhkt-then td em{font-style:normal;color:#868b99}#jhkt-then td em.on{color:#f0b429}#jhkt-then .v-held,#jhkt-then .v-edge{color:#26a69a}#jhkt-then .v-hint{color:#f0b429}#jhkt-then svg{max-width:none;display:block}#jhkt-then.mv td:nth-child(2) svg{display:inline-block;vertical-align:middle;margin-right:8px}@media(max-width:640px){#jhkt-then th:nth-child(3){display:none}#jhkt-then tr{display:flex;flex-wrap:wrap;border-top:1px solid var(--line,#2a2e39)}#jhkt-then td{border:0;flex:1 1 46%;box-sizing:border-box}#jhkt-then td:nth-child(3){flex:1 1 100%;padding-top:0}#jhkt-then tr:first-child{display:none}}#jhkt-then{position:fixed;z-index:100001;left:50%;top:56px;transform:translateX(-50%);width:min(860px,calc(100vw - 16px));max-height:calc(100vh - 76px);overflow:auto;box-sizing:border-box;background:var(--bg2,#1e222d);color:var(--fg,#d1d4dc);border:1px solid var(--line,#2a2e39);border-radius:8px;box-shadow:0 10px 30px rgba(0,0,0,.5);padding:14px 16px;font:13px/1.45 -apple-system,Segoe UI,Roboto,sans-serif}#jhkt-then p{margin:4px 0 8px}#jhkt-then h5{margin:12px 0 6px;font-size:11px;letter-spacing:.04em;text-transform:uppercase;color:#868b99}" +
      ".jhkt-l{display:flex;flex-wrap:wrap;gap:6px;margin-top:8px}.jhkt-l button{display:flex;align-items:center;gap:6px;background:none;border:1px solid var(--line,#2a2e39);border-radius:5px;color:inherit;font:inherit;padding:5px 8px;cursor:pointer}.jhkt-l button.off{opacity:.4}.jhkt-l i{width:12px;height:3px;border-radius:2px}.jhkt-l em{font-style:normal;color:#868b99;font-variant-numeric:tabular-nums}" +
      ".jhkt-b{background:none;border:1px solid #f0b429;color:#f0b429;border-radius:5px;font:inherit;padding:5px 10px;cursor:pointer;margin:0 0 6px}#jhkt-chip{position:fixed;z-index:60;display:flex;align-items:center;gap:7px;background:rgba(18,20,27,.92);color:#d1d4dc;border:1px solid #2a2e39;border-radius:5px;font:12px -apple-system,Segoe UI,Roboto,sans-serif;padding:4px 4px 4px 8px;cursor:pointer}#jhkt-chip i{width:12px;height:12px;border-radius:2px;opacity:.8}#jhkt-chip button{background:none;border:0;color:inherit;font-size:16px;line-height:1;cursor:pointer;padding:2px 6px}";
    (D.head || D.documentElement).appendChild(s);
  }
  function menuHtml() {
    var i = itemOf(on);
    return "<div class=lab>Chart tools from your notes</div>" + (W.JHKhalidLessons ? "<div class=row><button type=button class='go" + (W.JHKhalidLessons.state().on ? " on" : "") + "' data-ktool=lessons title='The signs of Wyckoff, Livermore and the others that held up when tested: how a big rise starts, what to stay away from, when a trend ends'>What your videos teach: starts, tops, the end of a trend</button></div>" : "") + (W.JHKhalidGroup ? "<div class=row><button type=button class='go' data-ktool=group title='Your videos say it more than anything else about picking a stock: find the strong group, buy its leader, never the laggard. Tested since 1998.'>The group first: leader or laggard?</button></div>" : "") + "<div class=row><button type=button class='go' data-ktool=takes title='What the symbol on the chart did in every S&P 500 fall of 10% or more, and how hard it should take the next one'>How it takes a fall: 1998, 2008, 2020 and the rest</button></div><div class=row><button type=button class='go' data-ktool=moves title='How closely the symbol on the chart goes with the dollar, yields, Fed money, oil and fear, and which links broke'>What it moves with: dollar, yields, Fed money</button></div><div class=row><button type=button class='go' data-ktool=then title='Today laid over 2000, 2007, 2020 and the other big tops'>Then and now: today against past tops</button></div>" +
      "<div class=row><button type=button class='go' data-ktool=levels title='The VIX at 30, the 10-year at 5%, the curve at zero and the other numbers your notes watch'>Your levels: where each one stands</button></div>" +
      "<div class=row><button type=button class='go" + (i ? " on" : "") + "' data-ktool=shade title='Paints the chart wherever one of your indicators stood at 80 or more. Open any indicator with its i to shade with that one.'>" + (i ? "✓ Shading: " + esc(i.name) : "Shade the chart with an indicator") + "</button></div>";
  }
  function press(t) {
    var b = t && t.closest ? t.closest("[data-ktool]") : null; if (!b) return "";
    if (b.getAttribute("data-ktool") === "lessons") { if (W.JHKhalidLessons) W.JHKhalidLessons.open(); return "then"; }
    if (b.getAttribute("data-ktool") === "group") { if (W.JHKhalidGroup) W.JHKhalidGroup.open(); return "then"; }
    if (b.getAttribute("data-ktool") === "then") { then(); return "then"; }
    if (b.getAttribute("data-ktool") === "levels") { levels(); return "then"; }
    if (b.getAttribute("data-ktool") === "moves") { moves(); return "then"; }
    if (b.getAttribute("data-ktool") === "takes") { takes(); return "then"; }
    shade(on ? "" : LAST || "braindanger"); return "shade";
  }
  Object.assign(api, { menuHtml: menuHtml, press: press, here: here, shade: shade, then: then, levels: levels, moves: moves, takes: takes, again: function (id) { if (id === on) { wipe(); paintShade(); } }, close: closeThen, css: css, state: function () { return { on: on, drawn: !!S.series, days: S.n || 0, lines: LS.s.length }; } });
  css();
  D.addEventListener("keydown", function (e) { if (e.key === "Escape") closeThen(); });
  D.addEventListener("click", function (e) { var p = D.getElementById("jhkt-then"); if (p && !p.contains(e.target) && !(e.target.closest && e.target.closest("[data-ktool],#khi-card"))) closeThen(); });
  setInterval(function () { paintShade(); paintLines(); }, 700);
})();
