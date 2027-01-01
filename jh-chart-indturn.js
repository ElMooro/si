/* jh-chart-indturn.js 1.0.0 (2027-01-01) - early turns on the indicator windows of chart.html.
   Khalid, Jan 1 2027 01:07 UTC, with a photo of the CCC bonds window on %YoY: "there has to be a better way to see early trend reversal
   on these indicators". The line changed color only when the year change crossed zero, months after it had turned.

   Three steps, from the earliest to the surest, all on a window's year-ago view (the last two also on the plain view):
     turn likely   the numbers of a year ago that the change is measured against are already known for the months ahead. Let the indicator
                   grow at its own long-run pace, and the year change of the next 13 weeks can be worked out (the dotted line). When that
                   stands half a usual three-month move or more the other way from where the line is heading, a turn is likely: amber arrow.
     turning       the line came back from its last top or bottom by one usual three-month move: the line changes color there.
     turned        it came back by two: red or green arrow.
   "Usual three-month move" = the middle size of the line's own 13-week moves over the five years before. Judged once a week on Friday's
   close with what was known then; a mark never moves or goes away later (only a publisher's own revisions can change it).
   Red = going the bad way for that indicator, green = the good way; where no side is bad, green is up and red is down.

   TESTED on the 112 gauges of the S&P 500 box, 25 ways of calling a turn, chosen on 1996-2010 and checked since 2011 (worked out again
   every day by scripts/spx_direction/turns.js, data/sp500-direction/turns.json), year change, since 2011 / before:
     turn likely   the line went that way over the next three months 83 / 80 of 100 times; in the middle case a week before the turn / in
                   its week; 85 / 65 of 100 turns had one
     turning       2 weeks after the turn, 99 / 97 of 100 turns caught; 32 / 29 of 100 such calls were false
     turned        5 / 4 weeks after, 93 / 90 caught, 15 / 13 false
     zero line     (the old color) 10 / 15 weeks after, 81 / 71 caught, 32 / 30 false
   Once a line has turned, where it goes next is a coin toss unless the dotted line agrees. And a turn of these indicators did not call the
   S&P 500: of 1,705 questions asked none beat luck after counting them all; total profits came nearest.
   jh-reskin-skip: red, green and amber carry meaning. */
(function () {
  "use strict";
  var VERSION = "1.0.0", DAY = 86400, WEEK = 7 * DAY, W0 = 1 * DAY;      // Jan 2 1970 was a Friday
  var RED = "#ef5350", GREEN = "#26a69a", AMBER = "#ffb300", GREY = "#868b99";
  var W = typeof window !== "undefined" ? window : null, D = W ? W.document : null, KEY = "jh-ind-turns";
  var SPAN = 13, YEAR = 52, PAST = 260, LEAST = 39, OLD = 200 * DAY, EARLY = 1, SURE = 2, AHEAD = 0.5;

  function num(x) { return typeof x === "number" && isFinite(x); }
  function sec(t) {
    if (typeof t === "number") return t;
    if (typeof t === "string") { var m = Date.parse(t.length <= 10 ? t + "T00:00:00Z" : t); return isFinite(m) ? m / 1000 : NaN; }
    return t && t.year ? Date.UTC(t.year, (t.month || 1) - 1, t.day || 1) / 1000 : NaN;
  }
  function friday(k) { return W0 + k * WEEK; }
  function weekOf(t) { return Math.floor((t - W0) / WEEK); }               // the last Friday on or before t
  function say(t, year) { return new Date(t * 1000).toLocaleDateString("en-US", year ? { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" } : { month: "short", day: "numeric", timeZone: "UTC" }); }
  function median(a) { if (!a.length) return NaN; var s = a.slice().sort(function (x, y) { return x - y; }); return s[s.length >> 1]; }

  /* the last reading known at each Friday's close, nothing once it is 200 days old. last: the moment of asking; a Friday counts once its day
     is over, so a mark made in the middle of it can't change by the evening */
  function weeks(t, v, last) {
    var T = [], V = [], i;
    for (i = 0; i < t.length; i++) if (num(t[i]) && num(v[i])) { T.push(t[i]); V.push(v[i]); }
    if (!T.length) return null;
    var a = weekOf(T[0] - 1) + 1, b = weekOf((num(last) ? last : T[T.length - 1] + DAY) - DAY), x = [], j = -1;
    for (i = a; i <= b; i++) {
      var end = friday(i) + DAY - 1;
      while (j + 1 < T.length && T[j + 1] <= end) j++;
      x.push(j >= 0 && end - T[j] <= OLD ? V[j] : NaN);
    }
    return { from: a, x: x };
  }
  function yearOn(x, mode) {
    var out = [], i, pct = mode === "pct";
    if (pct) for (i = YEAR; i < x.length; i++) if (num(x[i - YEAR]) && !(x[i - YEAR] > 0)) { pct = false; break; }
    for (i = 0; i < x.length; i++) { var b = x[i - YEAR]; out.push(i >= YEAR && num(b) && num(x[i]) ? (pct ? (x[i] / b - 1) * 100 : x[i] - b) : NaN); }
    return { y: out, pct: pct };
  }
  /* the usual size of a three-month move, as known each week */
  function usual(x) {
    var c = [], out = [], s = [], i;
    function at(v) { var lo = 0, hi = s.length; while (lo < hi) { var m = (lo + hi) >> 1; if (s[m] < v) lo = m + 1; else hi = m; } return lo; }
    for (i = 0; i < x.length; i++) {
      var d = i >= SPAN && num(x[i]) && num(x[i - SPAN]) ? Math.abs(x[i] - x[i - SPAN]) : NaN; c.push(d);
      if (num(d)) s.splice(at(d), 0, d);
      if (i >= PAST && num(c[i - PAST])) s.splice(at(c[i - PAST]), 1);
      var n = s.length; out.push(n >= LEAST ? (n % 2 ? s[n >> 1] : (s[n / 2 - 1] + s[n / 2]) / 2) : NaN);
    }
    return out;
  }
  /* the line turns when it has come back from its last top or bottom by k usual moves */
  function legs(x, S, k) {
    var dir = [], flips = [], cur = 0, hi = -1, lo = -1, i;
    for (i = 0; i < x.length; i++) {
      var v = x[i];
      if (num(v)) {
        if (hi < 0) hi = lo = i;
        if (v >= x[hi]) hi = i;
        if (v <= x[lo]) lo = i;
        var th = S[i] > 0 ? k * S[i] : 0;
        if (th) {
          if (cur >= 0 && hi < i && x[hi] - v >= th) { flips.push({ w: i, d: -1, e: hi }); cur = -1; lo = i; }
          else if (cur <= 0 && lo < i && v - x[lo] >= th) { flips.push({ w: i, d: 1, e: lo }); cur = 1; hi = i; }
        }
      }
      dir.push(cur);
    }
    return { dir: dir, flips: flips };
  }
  /* where the year change stands h weeks on if the level only keeps its own long-run pace (five years of it at least) */
  function ahead(x, i, h, pct, first) {
    if (first < 0 || i - first < PAST || !num(x[i]) || !num(x[i - YEAR + h])) return NaN;
    var b = x[i - YEAR + h];
    if (pct) { if (!(x[i] > 0 && x[first] > 0 && b > 0)) return NaN; return (x[i] * Math.exp(Math.log(x[i] / x[first]) / (i - first) * h) / b - 1) * 100; }
    return x[i] + (x[i] - x[first]) / (i - first) * h - b;
  }

  /* t, v: an indicator's readings (seconds, numbers). mode: "pct" | "chg" | "" (the plain line) */
  function calc(t, v, mode, last) {
    var w = weeks(t, v, last); if (!w || w.x.length < YEAR) return null;
    var x = w.x, yy = mode ? yearOn(x, mode) : { y: x, pct: false }, y = yy.y, S = usual(y), a = legs(y, S, EARLY), b = legs(y, S, SURE), i;
    var first = x.findIndex(num), F = [], marks = [], leg = 0, said = false, likely = [];
    for (i = 0; i < x.length; i++) {
      F.push(mode ? ahead(x, i, SPAN, yy.pct, first) : NaN);
      if (a.dir[i] !== leg) { leg = a.dir[i]; said = false; }
      if (!leg || !num(F[i]) || !num(y[i]) || !(S[i] > 0)) continue;
      var g = (F[i] - y[i]) * leg;                                      // below zero: the months ahead point the other way
      if (g >= 0) said = false;
      else if (!said && g < -AHEAD * S[i]) { likely.push({ w: i, d: -leg, k: "likely" }); said = true; }
    }
    marks = likely.concat(b.flips.map(function (f) { return { w: f.w, d: f.d, e: f.e, k: "turned" }; })).sort(function (p, q) { return p.w - q.w; });
    var n = y.length - 1; while (n >= 0 && !num(y[n])) n--;
    if (n < 0) return null;
    var out = { from: w.from, y: y, pct: yy.pct, mode: mode, S: S, F: F, dir: a.dir, sure: b.dir, flips: a.flips, turns: b.flips, likely: likely, marks: marks, n: n };
    out.now = state(out); out.record = record(out);
    if (mode) { out.path = []; for (i = 1; i <= SPAN; i++) out.path.push(ahead(x, n, i, yy.pct, first)); if (!out.path.every(num)) out.path = null; }
    return out;
  }
  function state(r) {
    var n = r.n, c = r.dir[n], s = r.sure[n], f = r.flips[r.flips.length - 1], u = r.turns[r.turns.length - 1], l = r.likely[r.likely.length - 1];
    var z = { y: r.y[n], f: num(r.F[n]) ? r.F[n] : null, k: "none", d: 0, since: null };
    if (!c) return z;
    if (l && l.w >= f.w && l.d === -c && r.F[n] !== null && (r.F[n] - r.y[n]) * c < 0) { z.k = "likely"; z.d = -c; z.since = l.w; }
    else if (c !== s) { z.k = "turning"; z.d = c; z.since = f.w; }                                // the early sign, not yet sure
    else { z.k = "turned"; z.d = s; z.since = u.w; }
    z.day = friday(r.from + z.since); z.weeks = n - z.since;
    return z;
  }
  /* how this indicator's own calls did: n calls, how many right, how many weeks from the real top or bottom (minus = before it) */
  function record(r) {
    var o = { from: friday(r.from + Math.max(0, r.y.findIndex(num))), turns: 0, likely: [0, 0], early: [0, 0], lag: {}, missed: {} }, L = { likely: [], early: [], zero: [] }, miss = { likely: 0, early: 0, zero: 0 };
    r.likely.forEach(function (m) { var a = r.y[m.w], b = r.y[m.w + SPAN]; if (num(a) && num(b)) { o.likely[0]++; if ((b - a) * m.d > 0) o.likely[1]++; } });
    r.flips.forEach(function (f, i) {
      var nx = r.flips[i + 1]; if (!nx) return;
      o.early[0]++; if (r.turns.some(function (u) { return u.d === f.d && u.w >= f.w && u.w < nx.w; }) || r.sure[f.w] === f.d) o.early[1]++;
    });
    r.turns.forEach(function (u, i) {
      var nx = r.turns[i + 1], pv = r.turns[i - 1], j; if (!nx || !pv) return;
      o.turns++;
      var l = r.likely.filter(function (m) { return m.d === u.d && m.w > pv.w && m.w <= u.w; }).sort(function (p, q) { return Math.abs(p.w - u.e) - Math.abs(q.w - u.e); })[0], e = r.flips.filter(function (m) { return m.d === u.d && m.w > u.e; })[0], z = -1;
      for (j = u.e + 1; j <= nx.e; j++) if (r.y[j] * u.d > 0 && !(r.y[j - 1] * u.d > 0)) { z = j; break; }
      if (l) L.likely.push(l.w - u.e); else miss.likely++;
      if (e && e.w <= nx.e) L.early.push(e.w - u.e); else miss.early++;
      if (z > 0) L.zero.push(z - u.e); else miss.zero++;
    });
    ["likely", "early", "zero"].forEach(function (k) { o.lag[k] = L[k].length ? median(L[k]) : null; o.missed[k] = miss[k]; });
    return o;
  }

  /* ---------------------------------------------------------------- words */
  function color(d, bad) { return !d ? GREY : bad ? (d === bad ? RED : GREEN) : d > 0 ? GREEN : RED; }
  function lagSay(n) { return n === 0 ? "the week of the top or bottom" : Math.abs(n) + (Math.abs(n) === 1 ? " week " : " weeks ") + (n < 0 ? "before" : "after") + " the top or bottom"; }
  function chip(z, small) {
    var a = z.d > 0 ? "▲ " : "▼ ", w = z.d > 0 ? "up" : "down";
    if (z.k === "none") return "";
    if (z.k === "likely") return a + (small ? "likely" : "turn " + w + " likely, since " + say(z.day));
    if (z.k === "turning") return a + (small ? "turning" : "turning " + w + ", " + say(z.day));
    return a + (small ? say(z.day) : w + " since " + say(z.day));
  }
  function per(a) { return a[0] ? Math.round(a[1] / a[0] * 100) : 0; }
  function words(r, name, bad) {
    var z = r.now, o = r.record, yr = !!r.mode, s = [];
    s.push((name ? name + ": " : "") + (z.k === "none" ? "not enough history to call a turn yet." : chip(z) + "."));
    if (num(z.f)) s.push((yr ? "Its year change reads " : "It reads ") + fmt(z.y, r.pct) + " now and about " + fmt(z.f, r.pct) + " in three months if it only keeps its own long-run pace, because the numbers it will be measured against are already known (dotted line).");
    s.push("Amber arrow: a turn is likely. Color change: it came back from its top or bottom by one usual three-month move. Red or green arrow: by two. " + (bad ? "Red is the bad way for this one (" + (bad > 0 ? "up" : "down") + "), green the good way." : "Green is up, red is down.") + " Judged on each Friday's close, and a mark never moves afterwards.");
    if (o.turns >= 4) {
      s.push("Its own record since " + say(o.from, true) + ", " + o.turns + " turns. " + (o.likely[0] >= 4 ? "Turn likely: " + lagSay(o.lag.likely) + " in the middle case, and the line went that way over the next three months " + o.likely[1] + " of " + o.likely[0] + " times; no mark before " + o.missed.likely + ". " : "") +
        "Color change: " + lagSay(o.lag.early) + ", and " + (o.early[0] - o.early[1]) + " of " + o.early[0] + " were false. " + (yr ? "Crossing zero, the old color: " + (o.lag.zero === null ? "never in time" : lagSay(o.lag.zero)) + ", and not at all for " + o.missed.zero + "." : ""));
    }
    s.push("This is about the indicator, not the market: on 112 indicators since 1996 their turns did not call the S&P 500 better than luck.");
    return s.join("\n");
  }
  function fmt(v, pct) { var a = Math.abs(v), d = a >= 100 ? 0 : a >= 1 ? 1 : 2; return (v < 0 ? "−" : "+") + a.toLocaleString("en-US", { maximumFractionDigits: d, minimumFractionDigits: d }) + (pct ? "%" : ""); }

  /* ---------------------------------------------------------------- on the chart */
  function prefs() { try { var m = JSON.parse(W.localStorage.getItem(KEY) || "{}"); return m && typeof m === "object" ? m : {}; } catch (e) { return {}; } }
  function def(id) { try { return W.JHSpx && W.JHSpx.def(id) || null; } catch (e) { return null; } }
  function home(id) { return /^(sp|kh-)/.test(id) || !!def(id); }          // on by itself in the S&P 500 box and the Khalid indicators, one press away elsewhere
  function wanted(id) { var m = prefs(); return m[id] === undefined ? home(id) : !!m[id]; }
  function want(id, on) { var m = prefs(); if (!!on === home(id)) delete m[id]; else m[id] = on ? 1 : 0; try { W.localStorage.setItem(KEY, JSON.stringify(m)); } catch (e) {} }
  function bar(p, i, n) {                                                   // the last second a bar stands for
    var t = sec(p[i].time); if (i + 1 < n) return sec(p[i + 1].time) - 1;
    return t + (i > 0 ? Math.min(40 * DAY, Math.max(DAY, t - sec(p[i - 1].time))) : DAY) - 1;
  }
  var SEEN = {};
  /* pts: the points the window is about to draw (the year-ago ones in a year-ago view); raw: the plain ones. -> {pts, marks} or null */
  function apply(a) {
    var pane = a.pane, id = a.id, f = def(id) || {}, bad = f.bad || 0, src = null, n = a.pts.length, i;
    if (pane.__jhit && pane.__jhit !== a.series) return null;
    if (a.series.jhTurnSkip || a.pts.filter(function (p) { return p && num(p.value); }).length < 60) return null;      // the chart also keeps an empty line in each window
    try { src = W.JHSpx && W.JHSpx.ids.indexOf(id) >= 0 ? W.JHSpx.data(id) : null; } catch (e) {}
    var t = src ? src.t : a.raw.map(function (p) { return p && num(p.value) ? sec(p.time) : NaN; }), v = src ? src.v : a.raw.map(function (p) { return p ? p.value : NaN; });
    var end = bar(a.pts, n - 1, n), today = Date.now() / 1000, r = calc(t, v, a.mode, Math.min(end + WEEK, today));
    if (!r) return null;
    pane.__jhit = a.series;
    var out = [], marks = [], k = 0, pair = !!(f.two && f.two[0] !== "Conditions");
    while (k < r.marks.length && friday(r.from + r.marks[k].w) < sec(a.pts[0].time)) k++;
    for (i = 0; i < n; i++) {
      var p = a.pts[i], q = {}, e = Math.min(bar(a.pts, i, n), today), wk = Math.min(weekOf(e) - r.from, r.n), key;
      for (key in p) q[key] = p[key];
      if (num(q.value) && a.mode && !pair) q.color = color(wk >= 0 ? r.dir[wk] : 0, bad);
      out.push(q);
      for (; k < r.marks.length && r.marks[k].w <= wk; k++) {
        if (!num(q.value)) continue;
        var m = r.marks[k], up = m.d > 0;
        marks.push({ time: p.time, position: up ? "belowBar" : "aboveBar", shape: up ? "arrowUp" : "arrowDown", color: m.k === "likely" ? AMBER : color(m.d, bad), size: m.k === "likely" ? 1 : 1.3, text: "" });
      }
    }
    if (r.path && a.add && !pane.__jhitF) {
      pane.__jhitF = true;
      try {
        var lo = Math.min.apply(null, r.path), hi = Math.max.apply(null, r.path);
        var line = a.add({ color: AMBER, lineWidth: 2, lineStyle: 1, lastValueVisible: false, priceLineVisible: false, crosshairMarkerVisible: false, title: "", priceFormat: { type: "custom", minMove: 0.01, formatter: function (x) { return fmt(x, r.pct); } },
          autoscaleInfoProvider: function () { return { priceRange: { minValue: lo, maxValue: hi } }; } });
        line.setData(future(a.pts, r.path));
        line.createPriceLine({ price: r.path[SPAN - 1], color: AMBER, lineWidth: 1, lineStyle: 1, lineVisible: false, axisLabelVisible: true, title: "in 3 months" });      // the dotted line can run past the edge, its end can't
      } catch (e2) {}
    }
    head(pane, id, r, f.n || "", bad);
    SEEN[id] = { view: a.mode, now: r.now, record: r.record, marks: marks.length, in3: r.now.f };
    return { pts: out, marks: marks };
  }
  /* the dotted line starts at the last point and runs 13 weeks on, in the chart's own steps */
  function future(pts, path) {
    var i = pts.length - 1; while (i > 0 && !num(pts[i].value)) i--;
    var t0 = sec(pts[i].time), g = i > 0 ? t0 - sec(pts[i - 1].time) : DAY, text = typeof pts[i].time === "string", out = [{ time: pts[i].time, value: pts[i].value }], k;
    var at = function (t) { return text ? new Date(t * 1000).toISOString().slice(0, 10) : t; };
    if (g > 20 * DAY) for (k = 1; k <= 3; k++) { var d = new Date(t0 * 1000); d.setUTCMonth(d.getUTCMonth() + k); out.push({ time: at(d.getTime() / 1000), value: path[Math.min(12, Math.round(k * 13 / 3) - 1)] }); }
    else if (g >= 5 * DAY) for (k = 1; k <= path.length; k++) out.push({ time: at(t0 + k * WEEK), value: path[k - 1] });
    else for (k = 1; k <= 91; k++) { var s = t0 + k * DAY, wd = new Date(s * 1000).getUTCDay(); if (wd === 0 || wd === 6) continue; var a = Math.floor((k - 1) / 7), lo = a ? path[a - 1] : pts[i].value; out.push({ time: at(s), value: lo + (path[Math.min(12, a)] - lo) * ((k - 1) % 7 + 1) / 7 }); }
    return out;
  }
  function css() {
    if (D.getElementById("jhit-css")) return;
    var s = D.createElement("style"); s.id = "jhit-css";
    s.textContent = ".osc-head.jhit .osc-n{white-space:nowrap}.osc-head.jhit .osc-v{white-space:nowrap;overflow:hidden;text-overflow:ellipsis;min-width:0;flex:0 1 auto}.osc-head .jhit-c{font:700 11px ui-monospace,SFMono-Regular,Menlo,monospace;margin-left:6px;padding:0 6px;border-radius:3px;border:1px solid currentColor;white-space:nowrap;cursor:help;line-height:16px;flex:none}@media (max-width:760px){.osc-head .jhit-c{font-size:10px;margin-left:3px;padding:0 3px}}";
    (D.head || D.documentElement).appendChild(s);
  }
  function head(pane, id, r, name, bad) {
    var h = pane.querySelector(".osc-head"); if (!h) return; css(); h.classList.add("jhit");
    var c = h.querySelector(".jhit-c"), z = r.now;
    if (!c) { c = D.createElement("span"); c.className = "jhit-c"; var v = h.querySelector(".jhiy-v") || h.querySelector(".osc-n"); if (v && v.nextSibling) h.insertBefore(c, v.nextSibling); else h.appendChild(c); }
    c.textContent = chip(z, W.innerWidth < 760); c.style.display = c.textContent ? "" : "none";
    c.style.color = z.k === "likely" ? AMBER : color(z.d, bad); c.title = words(r, name, bad);
  }

  var api = { version: VERSION, calc: calc, state: state, record: record, weeks: weeks, legs: legs, usual: usual, ahead: ahead, future: future, chip: chip, words: words, color: color, fmt: fmt, friday: friday, weekOf: weekOf,
    wanted: wanted, want: want, home: home, apply: apply, seen: function (id) { return id ? SEEN[id] || null : SEEN; } };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  if (W && D && !W.JHIndTurn) { W.JHIndTurn = api; if (W.JHIndYoY && W.JHIndYoY.turnsReady) W.JHIndYoY.turnsReady(); }
})();
