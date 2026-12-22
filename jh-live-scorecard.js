/* jh-live-scorecard.js 1.0.0 - every pick and final decision, logged the day it is made, against the S&P 500 (/live-scorecard.html).
 * Khalid, 2026-12-21 22:02 UTC: "Build all three", the second: log every pick and final decision from today against the S&P 500,
 * to see what works on real calls and not only in history tests.
 * Reads data/live-scorecard.json and data/live-scorecard/calls.json (justhodl-live-scorecard). S&P 500 first in every list, then
 * whatever leads. Live results and history tests are never mixed: the history verdict has its own column. */
(function (root) {
  "use strict";
  var VERSION = "1.0.0";
  var DOC = "/data/live-scorecard.json", CALLS = "/data/live-scorecard/calls.json";
  var COL = { spx: "#F0B429", bills: "#8c8c8c", up: "#22c55e", down: "#ef4444", grid: "#1c1c1c", txt: "#b8b8b8" };
  var LINE = ["#38bdf8", "#a78bfa", "#f472b6", "#34d399", "#a3e635", "#e879f9", "#d6d3d1", "#60a5fa", "#5eead4", "#fb7185", "#2dd4bf", "#c084fc", "#fda4af", "#bef264"];  // no amber: that is the S&P 500
  var FAMS = ["Best trades", "Final decisions", "Market timing", "Buy checklist", "Combined score", "Pick models", "Opportunity finder", "Theme heat", "Asset picker", "Regime board", "Sell signals", "Portfolio builder"];
  var MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

  function esc(s) { return String(s == null ? "" : s).replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;").replace(/'/g, "&#39;").replace(/"/g, "&quot;"); }
  function num(x) { return typeof x === "number" && isFinite(x); }
  function sgn(x) { return x > 0 ? "+" : x < 0 ? "\u2212" : ""; }
  function pc(x, d) { if (!num(x)) return "&ndash;"; d = d == null ? 1 : d; var v = Number((Math.abs(x) * 100).toFixed(d)); return (v ? sgn(x) : "") + (Math.abs(x) * 100).toFixed(d) + "%"; }
  function pp(x, d) { if (!num(x)) return "&ndash;"; d = d == null ? 1 : d; var v = Number((Math.abs(x) * 100).toFixed(d)); return (v ? sgn(x) : "") + (Math.abs(x) * 100).toFixed(d) + " pts"; }
  function cls(x) { return !num(x) || Math.abs(x) < 0.0005 ? "" : x > 0 ? "pos" : "neg"; }
  function price(x) { if (!num(x)) return "&ndash;"; var a = Math.abs(x); return a >= 1000 ? x.toLocaleString("en-US", { maximumFractionDigits: 0 }) : a >= 1 ? x.toFixed(2) : x.toPrecision(3); }
  function day(s) { s = String(s || "").slice(0, 10); var p = s.split("-"); return p.length === 3 ? MON[+p[1] - 1] + " " + (+p[2]) + (p[0] !== "2026" ? " '" + p[0].slice(2) : "") : "&ndash;"; }
  function plural(n, w) { return Number(n).toLocaleString("en-US") + " " + (n === 1 ? w : /y$/.test(w) ? w.slice(0, -1) + "ies" : w + "s"); }
  function isSell(k) { return k === "sell" || k === "wide_sell"; }

  var HIST = { edge: ["PROVEN", "edge"], risk: ["CUTS RISK", "risk"], weak: ["WEAK EDGE", "none"], none: ["NO EDGE", "none"], untested: ["NOT TESTED", "none"] };
  function histTag(h, note) { var t = HIST[h]; return t ? "<span class='pm-v " + t[1] + "' title='" + esc(note || "History test, not live results") + "'>" + t[0] + "</span>" : "<span class='pm-dim'>&ndash;</span>"; }
  var LIVE = { early: ["TOO EARLY", "none"], works: ["WORKING", "edge"], fails: ["NOT WORKING", "bad"], unclear: ["NO CLEAR LEAD", "none"], same: ["SAME AS INDEX", "none"] };
  function liveTag(v) {
    v = v || {}; var t = LIVE[v.status] || LIVE.early;
    var note = v.status === "early" || !v.status ? "Day " + (v.sessions || 0) + " of " + (v.need || 126) + ": a verdict needs about six months" : "t " + v.t + " over " + v.weeks + " weeks";
    return "<span class='pm-v " + t[1] + "' title='" + esc(note) + "'>" + t[0] + "</span>";
  }

  /* what a list says today, in a few words */
  function saysNow(r) {
    if (r.kind === "timing") return num(r.expo) ? (r.expo >= 1 ? "In the S&amp;P 500" : r.expo <= 0 ? "Out: Treasury bills" : Math.round(r.expo * 100) + "% in the S&amp;P 500") : "No call now";
    if (r.kind === "book") { var k = Object.keys(r.weights || {}); return k.length ? plural(k.length, "holding") : r.text ? "Treasury bills" : "&ndash;"; }
    var w = isSell(r.kind) ? "to avoid" : "to buy";
    if (r.status === "missing" || r.status === "stale" || r.status === "unreadable") return "<span class='warn'>not read today</span>";
    return r.open ? plural(r.open, "name") + " " + w : "Nothing " + w;
  }

  /* ---------------------------------------------------------------- tiles */
  function tilesHtml(d) {
    var c = d.counts || {}, n = d.sessions || 0, need = d.need_sessions || 126, b = d.bench || {};
    var act = (d.rows || []).filter(function (r) { return num(r.lead); }), up = act.filter(function (r) { return r.lead > 0.00005; }).length;
    var mac = (d.macro || []).filter(function (m) { return num(m.ok); }), mok = mac.filter(function (m) { return m.ok; }).length;
    var T = function (lbl, big, say, k) { return "<div class='pm-tile'><div class='lbl'>" + lbl + "</div><div class='big " + (k || "") + "'>" + big + "</div><div class='say'>" + say + "</div></div>"; };
    var con = d.conclusion || {};
    return "<div class='pm-tiles'>" +
      T("S&amp;P 500 since the first close", num(b.spx) ? pc(b.spx) : "Starting", num(b.spx) ? "Since the " + day(d.first_close) + " close, dividends included. Treasury bills " + pc(b.bills, 2) + "." : d.first_close ? "Every call is in at the " + day(d.first_close) + " close." : "Calls start at the next US close, not at the price they were logged.", cls(b.spx)) +
      T("Lists ahead of the S&amp;P 500", act.length ? up + " of " + act.length : "Not yet", act.length ? "Buy lists that gained more, sell lists that did worse, timing signals and fund mixes that came out ahead." : plural(c.lists || 0, "list") + " followed, none has a result yet.") +
      T("Calls that were right", c.graded ? Math.round(100 * c.right / c.graded) + "%" : "Not yet", c.graded ? Number(c.right).toLocaleString("en-US") + " right and " + Number(c.graded - c.right).toLocaleString("en-US") + " wrong so far, open calls included." : Number(c.calls || 0).toLocaleString("en-US") + " calls logged, none has a result yet.") +
      T("Final decision today", esc(con.stance || "\u2013"), esc((con.text || "").split(". ").slice(0, 3).join(". ")), con.stance === "Defensive" ? "neg" : con.stance === "Offensive" ? "pos" : "") +
      T("Macro calls going its way", mac.length ? mok + " of " + mac.length : "Not yet", mac.length ? "Checked against the official numbers since each call was logged." : "Risk, growth, inflation, liquidity, credit and rates, checked against the official numbers.") +
      "<div class='pm-tile'><div class='lbl'>Until a verdict</div><div class='big'>Day " + n + " of " + need + "</div><div class='ls-prog'><i style='width:" + Math.min(100, 100 * n / need).toFixed(1) + "%'></i></div><div class='say'>" + (n < need ? "A lead this young can be luck, so nothing here is called working or not until then." : "Verdicts are on: a steady lead or lag over 5-day blocks.") + "</div></div></div>";
  }

  /* ---------------------------------------------------------------- race chart */
  function series(d, ids, view) {
    var idx = {}; (d.dates || []).forEach(function (x, i) { idx[x] = i; });
    var spx = d.spx || [], out = [];
    function yo(v) { return v.map(function (x, i) { return i >= 252 && num(x) && num(v[i - 252]) ? (x / v[i - 252] - 1) * 100 : null; }); }
    if (view !== "lead") out.push({ id: "spx", name: "S&P 500", c: COL.spx, w: 3, v: view === "yoy" ? yo(spx) : spx });
    if (view === "value") out.push({ id: "bills", name: "Treasury bills", c: COL.bills, w: 1.2, v: d.bills || [] });
    ids.forEach(function (id, k) {
      var n = (d.nav || {})[id], r = (d.rows || []).filter(function (x) { return x.id === id; })[0]; if (!n || !r) return;
      var a = idx[n.from]; if (a == null) return;
      var v = (d.dates || []).map(function () { return null; }), base = spx[a] / 100;
      n.v.forEach(function (x, i) { v[a + i] = view === "lead" ? (x / (spx[a + i] / spx[a] * 100) - 1) * 100 * (isSell(r.kind) ? -1 : 1) : x * base; });
      out.push({ id: id, name: r.name, c: LINE[k % LINE.length], w: 1.6, v: view === "yoy" ? yo(v) : v });
    });
    return out;
  }
  function drawRace(host, d, ids, view, win) {
    var S = series(d, ids, view), n = (d.dates || []).length, doc = win.document;
    if (n < 2 || (view === "yoy" && n < 254)) {
      host.innerHTML = "<div class='pm-empty'>" + (view === "yoy" ? "The change-on-a-year view opens once the log is a year old." : n === 1 ? "Every line starts at 100 at the " + day(d.first_close) + " close. The first move shows after the next close." : "The lines start at the first US close after the first log. What each list holds is below.") + "</div>"; return;
    }
    host.innerHTML = ""; var W = Math.max(320, host.clientWidth || 900), H = W < 600 ? 300 : 420, dpr = win.devicePixelRatio || 1;
    var cv = doc.createElement("canvas"); cv.width = W * dpr; cv.height = H * dpr; cv.style.cssText = "width:" + W + "px;height:" + H + "px;display:block"; host.appendChild(cv); host.style.position = "relative";
    var g = cv.getContext("2d"); g.scale(dpr, dpr); g.font = "11px IBM Plex Mono,monospace";
    var L = 8, R = W < 600 ? 60 : 290, T = 14, B = 24, lo = Infinity, hi = -Infinity;
    S.forEach(function (s) { s.v.forEach(function (x) { if (num(x)) { lo = Math.min(lo, x); hi = Math.max(hi, x); } }); });
    var pad = (hi - lo || 1) * 0.08; lo -= pad; hi += pad;
    var X = function (i) { return L + i / (n - 1) * (W - L - R); }, Y = function (v) { return T + (hi - v) / (hi - lo) * (H - T - B); };
    var step = Math.pow(10, Math.floor(Math.log10((hi - lo) / 4))), q = (hi - lo) / 4 / step; step *= q > 5 ? 10 : q > 2 ? 5 : q > 1 ? 2 : 1;
    var dg = step < 1 ? (step < 0.1 ? 2 : 1) : 0;
    g.fillStyle = COL.txt; g.strokeStyle = COL.grid; g.lineWidth = 1;
    for (var y = Math.ceil(lo / step) * step; y <= hi; y += step) { g.beginPath(); g.moveTo(L, Y(y)); g.lineTo(W - R, Y(y)); g.stroke(); g.fillText(y.toFixed(dg) + (view === "value" ? "" : "%"), L + 2, Y(y) - 3); }
    if (view !== "value" && lo < 0 && hi > 0) { g.strokeStyle = COL.spx; g.setLineDash([4, 4]); g.beginPath(); g.moveTo(L, Y(0)); g.lineTo(W - R, Y(0)); g.stroke(); g.setLineDash([]); }
    var every = Math.max(1, Math.ceil(n / (W < 600 ? 4 : 8))); g.fillStyle = COL.txt;
    for (var i = 0; i < n - every / 2; i += every) g.fillText(day(d.dates[i]).replace("&ndash;", ""), X(i), H - 8);
    S.slice().reverse().forEach(function (s) { g.strokeStyle = s.c; g.lineWidth = s.w; g.beginPath(); var on = false; s.v.forEach(function (x, i) { if (!num(x)) { on = false; return; } if (on) g.lineTo(X(i), Y(x)); else { g.moveTo(X(i), Y(x)); on = true; } }); g.stroke(); });
    var ends = S.map(function (s) { var i = s.v.length - 1; while (i >= 0 && !num(s.v[i])) i--; return i < 0 ? null : { s: s, v: s.v[i], y: Y(s.v[i]) }; }).filter(Boolean).sort(function (a, b) { return a.y - b.y; });
    ends.forEach(function (e, i) { if (i && e.y < ends[i - 1].y + 13) e.y = ends[i - 1].y + 13; });
    var over = ends.length ? ends[ends.length - 1].y - (H - B) : 0; if (over > 0) ends.forEach(function (e) { e.y -= over; });
    ends.forEach(function (e) { g.fillStyle = e.s.c; var t = (view === "value" ? e.v.toFixed(1) : sgn(e.v) + Math.abs(e.v).toFixed(1) + "%"); g.fillText(W < 600 ? t : t + " " + (e.s.name.length > 34 ? e.s.name.slice(0, 33) + "\u2026" : e.s.name), W - R + 6, e.y + 4); });
    var tip = doc.createElement("div"); tip.className = "pm-tip"; tip.style.display = "none"; host.appendChild(tip);
    cv.addEventListener("mousemove", function (ev) {
      var bx = cv.getBoundingClientRect(), i = Math.max(0, Math.min(n - 1, Math.round((ev.clientX - bx.left - L) / (W - L - R) * (n - 1))));
      var rows = S.filter(function (s) { return num(s.v[i]); }).sort(function (a, b) { return (b.id === "spx") - (a.id === "spx") || b.v[i] - a.v[i]; });
      tip.innerHTML = "<b>" + day(d.dates[i]) + "</b>" + rows.map(function (s) { return "<br><span style='color:" + s.c + "'>&#9632;</span> " + esc(s.name) + " " + (view === "value" ? s.v[i].toFixed(2) : sgn(s.v[i]) + Math.abs(s.v[i]).toFixed(2) + "%"); }).join("");
      tip.style.display = "block"; tip.style.left = Math.min(X(i) + 12, W - tip.offsetWidth - 4) + "px"; tip.style.top = "10px";
    });
    cv.addEventListener("mouseleave", function () { tip.style.display = "none"; });
  }

  /* ---------------------------------------------------------------- scoreboard: S&P 500 first, then the leaders */
  var SORTS = { lead: 1, ret: 1, right: 1, avg_lead: 1, w7: 1, w30: 1, w91: 1, calls: 1, mdd: 1 };
  function val(r, k) { if (k === "right") return r.graded ? r.right / r.graded : null; if (/^w\d/.test(k)) { var w = (r.windows || {})[k.slice(1)]; return w ? w.lead : null; } return num(r[k]) ? r[k] : null; }
  function sortRows(rows, k, dir) {
    if (!SORTS[k]) return rows.slice();
    return rows.map(function (r, i) { return [r, i, val(r, k)]; }).sort(function (a, b) { if (a[2] == null && b[2] == null) return a[1] - b[1]; if (a[2] == null) return 1; if (b[2] == null) return -1; return (dir === "asc" ? 1 : -1) * (a[2] - b[2]) || a[1] - b[1]; }).map(function (x) { return x[0]; });
  }
  function boardHtml(d, fam, sort) {
    sort = sort || { k: "lead", dir: "desc" };
    var b = d.bench || {}, H = function (k, t, tip) { return "<th" + (k ? " data-ls-sort='" + k + "'" : "") + " class='num" + (sort.k === k ? " cur" : "") + "' title='" + esc(tip || "") + "'>" + t + "</th>"; };
    var h = "<div class='pm-scroll'><table class='pm-tbl pm-score'><tr><th>#</th><th>List</th><th>Says now</th>" + H("calls", "Calls", "Logged so far, open and closed") + H("ret", "Return", "Following it from its first log: equal parts, or its own share") + H("", "S&amp;P 500", "Over the same closes") +
      H("lead", "Lead", "For sell lists: how much worse than the S&P 500 the names did") + H("right", "Right", "Share of calls that beat the S&P 500 (sells: did worse)") + H("w7", "1 week", "Average lead of calls a week after") + H("w30", "1 month") + H("w91", "3 months") + H("mdd", "Worst fall") +
      "<th>Live verdict</th><th title='Not live results: what each one showed on past data'>History test</th></tr>";
    h += "<tr class='bench'><td></td><td class='nm'>S&amp;P 500</td><td>The line to beat</td><td></td><td class='num " + cls(b.spx) + "'>" + pc(b.spx) + "</td><td class='num " + cls(b.spx) + "'>" + pc(b.spx) + "</td><td class='num'>0.0 pts</td><td></td><td></td><td></td><td></td><td class='num'>" + pc(minDd(d.spx)) + "</td><td></td><td></td></tr>";
    var rows = sortRows((d.rows || []).filter(function (r) { return !fam || fam === "all" || r.family === fam; }), sort.k, sort.dir);
    rows.forEach(function (r, i) {
      var W = function (k) { var w = (r.windows || {})[k]; return "<td class='num " + (w ? cls(w.lead) : "") + "'" + (w ? " title='" + esc(w.n + " calls, " + Math.round(100 * w.right) + "% right") + "'" : "") + ">" + (w ? pp(w.lead) : "&ndash;") + "</td>"; };
      h += "<tr data-id='" + esc(r.id) + "'><td class='num pm-dim'>" + (i + 1) + "</td><td class='nm'>" + (isSell(r.kind) ? "<span class='ls-side s'>SELL</span> " : r.kind === "timing" ? "<span class='ls-side t'>TIMING</span> " : r.kind === "book" ? "<span class='ls-side b'>MIX</span> " : "<span class='ls-side'>BUY</span> ") + esc(r.name) + "</td><td>" + saysNow(r) + "</td><td class='num'>" +
        (num(r.calls) ? Number(r.calls).toLocaleString("en-US") : r.kind === "timing" && r.changes > 1 ? r.changes : "") + "</td><td class='num " + cls(r.ret) + "'>" + pc(r.ret) + "</td><td class='num'>" + pc(r.spx) + "</td><td class='num " + cls(r.lead) + "'><b>" + pp(r.lead) + "</b></td><td class='num'>" +
        (r.graded ? Math.round(100 * r.right / r.graded) + "%" : "&ndash;") + "</td>" + W("7") + W("30") + W("91") + "<td class='num'>" + pc(r.mdd) + "</td><td>" + liveTag(r.verdict) + "</td><td>" + histTag(r.hist, r.hist_note) + "</td></tr>";
    });
    return h + "</table></div>";
  }
  function minDd(v) { if (!v || v.length < 2) return null; var t = v[0], m = 0; v.forEach(function (x) { t = Math.max(t, x); m = Math.min(m, x / t - 1); }); return m; }

  /* ---------------------------------------------------------------- how much of the S&P 500 each timing signal holds */
  function timingHtml(d) {
    var rows = (d.rows || []).filter(function (r) { return r.kind === "timing"; }).sort(function (a, b) { return (num(b.expo) ? b.expo : -1) - (num(a.expo) ? a.expo : -1); });
    if (!rows.length) return "";
    var got = rows.filter(function (r) { return num(r.expo); }), avg = got.length ? got.reduce(function (a, r) { return a + r.expo; }, 0) / got.length : null;
    var bar = function (nm, e, txt, k, id) { return "<div class='ls-trow" + (k ? " bench" : "") + "'" + (id ? " data-id='" + esc(id) + "'" : "") + "><span class='ls-tn'>" + nm + "</span><span class='ls-tt'><i style='width:" + (num(e) ? Math.max(0.6, 100 * e) : 0) + "%;background:" + (k ? COL.spx : !num(e) ? "#333" : e >= 1 ? "#15803d" : e > 0 ? "#b45309" : "#b91c1c") + "'></i></span><span class='ls-tv'>" + txt + "</span></div>"; };
    return "<div class='ls-panel'>" + bar("S&amp;P 500, always held", 1, "100%", true) + rows.map(function (r) { return bar(esc(r.name), r.expo, (num(r.expo) ? Math.round(100 * r.expo) + "%" : "no call") + (r.since ? " <span class='pm-dim'>since " + day(r.since) + "</span>" : ""), false, r.id); }).join("") +
      (avg == null ? "" : "<p class='pm-note'>On average they hold <b>" + Math.round(100 * avg) + "%</b> of the S&amp;P 500 and keep the rest in Treasury bills.</p>") + "</div>";
  }

  /* ---------------------------------------------------------------- where the lists agree */
  function unpack(c) { var f = (c || {}).fields || []; return ((c || {}).rows || []).map(function (r) { var o = {}; f.forEach(function (k, i) { if (r[i] != null) o[k] = r[i]; }); return o; }); }
  function agree(calls, n) {
    var by = {};
    calls.forEach(function (e) { if (e.t1) return; var a = by[e.k] = by[e.k] || { k: e.k, n: e.n, b: [], s: [] }; if (!a.n && e.n) a.n = e.n; (e.s === "sell" ? a.s : a.b).push(e.q); });
    var all = Object.keys(by).map(function (k) { return by[k]; });
    var spy = by.SPY || { k: "SPY", n: "S&P 500", b: [], s: [] };
    var rest = all.filter(function (a) { return a.k !== "SPY"; });
    var up = rest.filter(function (a) { return a.b.length - a.s.length >= 2; }).sort(function (x, y) { return (y.b.length - y.s.length) - (x.b.length - x.s.length) || y.b.length - x.b.length || (x.k < y.k ? -1 : 1); }).slice(0, n || 18);
    var dn = rest.filter(function (a) { return a.s.length - a.b.length >= 1 && a.s.length >= 1; }).sort(function (x, y) { return (y.s.length - y.b.length) - (x.s.length - x.b.length) || (x.k < y.k ? -1 : 1); }).slice(0, 12);
    return { spy: spy, up: up, down: dn };
  }
  function agreeHtml(calls, names) {
    if (!calls.length) return "<div class='pm-empty'>No open calls.</div>";
    var A = agree(calls), mx = 1; [A.spy].concat(A.up, A.down).forEach(function (a) { mx = Math.max(mx, a.b.length, a.s.length); });
    var R = function (a, k) {
      var w = function (l) { return l.map(function (q) { return (names[q] || q); }).join(", "); };
      return "<div class='ls-arow" + (k ? " bench" : "") + "' data-ls-find='" + esc(a.k) + "' title='" + esc((a.b.length ? "Buy: " + w(a.b) + ". " : "") + (a.s.length ? "Sell: " + w(a.s) + "." : "")) + "'><span class='ls-an'><b>" + esc(a.k) + "</b> <span class='pm-dim'>" + esc(a.k === "SPY" ? "S&P 500" : a.n || "") + "</span></span><span class='ls-ab l'><i style='width:" + (100 * a.s.length / mx) + "%'></i>" + (a.s.length ? "<em>" + a.s.length + "</em>" : "") + "</span><span class='ls-ab r'><i style='width:" + (100 * a.b.length / mx) + "%'></i>" + (a.b.length ? "<em>" + a.b.length + "</em>" : "") + "</span></div>";
    };
    return "<div class='ls-panel'><div class='ls-arow ls-ahead'><span>Name</span><span class='l'>Lists saying sell or avoid</span><span>Lists saying buy</span></div>" + R(A.spy, true) +
      A.up.map(function (a) { return R(a); }).join("") + (A.down.length ? "<div class='ls-gap'></div>" + A.down.map(function (a) { return R(a); }).join("") : "") + "</div>";
  }

  /* ---------------------------------------------------------------- heat map: lead by week */
  function weeks(d) {
    var D = d.dates || [], out = [], a = 0;
    function wk(s) { var t = new Date(s + "T00:00:00Z"), dow = (t.getUTCDay() + 6) % 7; t.setUTCDate(t.getUTCDate() - dow); return t.toISOString().slice(0, 10); }
    for (var i = 1; i < D.length; i++) { if (i === D.length - 1 || wk(D[i + 1]) !== wk(D[i])) { out.push([a, i]); a = i; } }
    return out.slice(-26);
  }
  function shade(x, span) { if (!num(x) || Math.abs(x) < 0.0005) return "#0f0f0f"; var t = Math.max(-1, Math.min(1, x / span)), a = 0.12 + 0.78 * Math.abs(t); return t >= 0 ? "rgba(34,197,94," + a.toFixed(2) + ")" : "rgba(239,68,68," + a.toFixed(2) + ")"; }
  function heatHtml(d) {
    var W = weeks(d), D = d.dates || [], spx = d.spx || [];
    if (!W.length) return "<div class='pm-empty'>One column a week, green where a list did better than the S&amp;P 500 that week. The first column fills after the first two closes.</div>";
    var h = "<div class='pm-scroll'><table class='pm-tbl ls-heat'><tr><th>List</th>" + W.map(function (w) { return "<th class='num'>" + day(D[w[1]]) + "</th>"; }).join("") + "<th class='num'>All</th></tr>";
    h += "<tr class='bench'><td class='nm'>S&amp;P 500 itself</td>" + W.map(function (w) { var x = spx[w[1]] / spx[w[0]] - 1; return "<td class='num'>" + pc(x) + "</td>"; }).join("") + "<td class='num'>" + pc((d.bench || {}).spx) + "</td></tr>";
    (d.rows || []).forEach(function (r) {
      var n = (d.nav || {})[r.id]; if (!n || !num(r.lead)) return; var a = D.indexOf(n.from);
      h += "<tr data-id='" + esc(r.id) + "'><td class='nm'>" + esc(r.name) + "</td>" + W.map(function (w) {
        var i = w[0] - a, j = w[1] - a; if (j <= 0) return "<td class='num'></td>"; i = Math.max(0, i);
        var x = (n.v[j] / n.v[i] - 1) - (spx[w[1]] / spx[a + i] - 1); if (isSell(r.kind)) x = -x;
        return "<td class='num' style='background:" + shade(x, 0.03) + "'>" + pc(x).replace("%", "") + "</td>";
      }).join("") + "<td class='num' style='background:" + shade(r.lead, 0.06) + "'>" + pc(r.lead).replace("%", "") + "</td></tr>";
    });
    return h + "</table></div>";
  }

  /* ---------------------------------------------------------------- final decisions and macro calls */
  function decisionsHtml(d) {
    var L = (d.decisions || []), P = { best_trades: 0, dec_buy: 1, dec_sell: 2, sec_buy: 3, sec_sell: 4 }, T = { best_trades: "Best trades", dec_buy: "Favor", dec_sell: "Reduce", sec_buy: "Favored sectors", sec_sell: "Weakest sectors" };
    var b = d.bench || {};
    var h = "<div class='pm-scroll'><table class='pm-tbl'><tr><th>Call</th><th>Name</th><th>Logged</th><th class='num'>Price then</th><th class='num'>In at</th><th class='num'>Return</th><th class='num'>S&amp;P 500</th><th>So far</th></tr>" +
      "<tr class='bench'><td></td><td class='nm'>S&amp;P 500</td><td>" + day(d.started) + "</td><td></td><td class='num'>" + (d.first_close ? day(d.first_close) : "next close") + "</td><td class='num " + cls(b.spx) + "'>" + pc(b.spx) + "</td><td></td><td></td></tr>";
    L.slice().sort(function (x, y) { return P[x.q] - P[y.q] || (x.r || 99) - (y.r || 99); }).forEach(function (e, i, arr) {
      if (!i || arr[i - 1].q !== e.q) h += "<tr class='grp'><td colspan='8'>" + T[e.q] + "</td></tr>";
      h += "<tr data-ls-find='" + esc(e.k) + "'><td><span class='ls-side" + (e.s === "sell" ? " s'>SELL" : "'>BUY") + "</span></td><td class='nm'><b>" + esc(e.k) + "</b> <span class='pm-dim'>" + esc(e.n || "") + "</span></td><td>" + day(e.t0) + "</td><td class='num'>" + price(e.c) + "</td><td class='num'>" + (e.e ? day(e.e) + " " + price(e.ep) : "next close") + "</td><td class='num " + cls(e.ret) + "'>" + pc(e.ret) + "</td><td class='num'>" + pc(e.ben) + "</td><td>" + okTag(e) + "</td></tr>";
    });
    return h + "</table></div>";
  }
  function okTag(e) { if (e.np) return "<span class='pm-dim'>no price</span>"; if (!num(e.ok)) return "<span class='pm-dim'>waiting</span>"; return e.ok ? "<span class='pos'>right</span>" : "<span class='neg'>wrong</span>"; }
  function macroHtml(d) {
    var M = (d.macro || []).slice().reverse(); if (!M.length) return "";
    var base = function (m) { var b = m.base || {}, k = Object.keys(b); return k.length ? k.map(function (s) { return esc(s === "BAMLH0A0HYM2" ? "High yield spread" : s === "DGS10" ? "10-year yield" : s === "CPIAUCSL" ? "CPI, 12 months" : s === "INDPRO" ? "Output, 12 months" : s === "PAYEMS" ? "Jobs, 12 months" : s === "NFCI" ? "Financial conditions" : s) + " " + b[s][1].toFixed(2) + " <span class='pm-dim'>" + day(b[s][0]) + "</span>"; }).join("<br>") : "S&amp;P 500 over bills"; };
    var h = "<div class='pm-scroll'><table class='pm-tbl'><tr><th>Topic</th><th>Call</th><th>Logged</th><th>Reading then</th><th class='num'>Moved since</th><th>So far</th><th>Judged</th><th>History test</th></tr>";
    M.forEach(function (m) {
      var dir = m.call === "up" ? 1 : m.call === "down" ? -1 : 0;
      h += "<tr><td class='nm'>" + esc(m.n) + "</td><td>" + esc(m.label) + "</td><td>" + day(m.t0) + "</td><td>" + base(m) + "</td><td class='num'>" + (num(m.chg) ? sgn(m.chg) + Math.abs(m.chg).toFixed(2) + " <span class='pm-dim'>" + esc(m.unit || "") + "</span>" : "&ndash;") + "</td><td>" + (!dir ? "<span class='pm-dim'>no direction called</span>" : num(m.ok) ? (m.ok ? "<span class='pos'>" + (m.done ? "right" : "going its way") + "</span>" : "<span class='neg'>" + (m.done ? "wrong" : "against it") + "</span>") : "<span class='pm-dim'>waiting for new data</span>") + "</td><td>" + (m.due ? day(m.due) : "in " + m.h + " months") + "</td><td>" + histTag({ "cuts risk": "risk", "no edge": "none", "weak edge": "weak" }[m.hist] || m.hist) + "</td></tr>";
    });
    return h + "</table></div><p class='pm-note'>Plus means the way the topic's name points: looser money, narrower spreads, higher yields, faster growth or inflation. One call per topic a month, and a new one if it flips.</p>";
  }

  /* ---------------------------------------------------------------- the calls themselves */
  function filterCalls(calls, f) {
    f = f || {}; var q = String(f.q || "").trim().toUpperCase();
    return calls.filter(function (e) {
      if (f.list && f.list !== "all" && e.q !== f.list) return false;
      if (f.side && f.side !== "all" && e.s !== f.side) return false;
      if (f.state === "open" && e.t1) return false; if (f.state === "closed" && !e.t1) return false;
      if (f.state === "right" && e.ok !== 1) return false; if (f.state === "wrong" && e.ok !== 0) return false;
      if (q && String(e.k).toUpperCase().indexOf(q) !== 0 && String(e.n || "").toUpperCase().indexOf(q) < 0) return false;
      return true;
    });
  }
  function lead(e) { return num(e.ret) && num(e.ben) ? (e.s === "sell" ? -1 : 1) * (e.ret - e.ben) : null; }
  function callsHtml(calls, names, limit, d) {
    var ord = {}; ((d || {}).sources || []).forEach(function (s, i) { ord[s.id] = i + 1; });   // no results yet: best trades, then final decisions, then the rest in the page's own order
    var L = calls.slice().sort(function (a, b) { var x = lead(a), y = lead(b); if (x == null && y == null) return (ord[a.q] || 0) - (ord[b.q] || 0) || (a.r0 || 999) - (b.r0 || 999); if (x == null) return 1; if (y == null) return -1; return y - x; });
    var b = (d || {}).bench || {};
    var h = "<div class='pm-scroll'><table class='pm-tbl'><tr><th></th><th>Name</th><th>List</th><th>Logged</th><th class='num'>Price then</th><th>In at</th><th class='num'>Now / out</th><th class='num'>Return</th><th class='num'>S&amp;P 500</th><th class='num'>Lead</th><th>Result</th></tr>" +
      "<tr class='bench'><td></td><td class='nm'>S&amp;P 500</td><td>The line to beat</td><td></td><td></td><td>" + ((d || {}).first_close ? day(d.first_close) : "next close") + "</td><td></td><td class='num " + cls(b.spx) + "'>" + pc(b.spx) + "</td><td class='num'>" + pc(b.spx) + "</td><td class='num'>0.0 pts</td><td></td></tr>";
    L.slice(0, limit).forEach(function (e) {
      var l = lead(e);
      h += "<tr><td><span class='ls-side" + (e.s === "sell" ? " s'>SELL" : "'>BUY") + "</span></td><td class='nm'><a href='/chart.html?symbol=" + encodeURIComponent(e.k) + "'>" + esc(e.k) + "</a> <span class='pm-dim'>" + esc(e.n || "") + (e.o ? " (called as " + esc(e.o) + ")" : "") + "</span></td><td>" + esc(names[e.q] || e.q) + (num(e.r0) ? " <span class='pm-dim'>#" + e.r0 + "</span>" : "") + "</td><td>" + day(e.t0) + "</td><td class='num'>" + price(e.c) + "</td><td>" + (e.e ? day(e.e) + " " + price(e.ep) : "next close") + "</td><td class='num'>" + (e.x ? price(e.xp) + " <span class='pm-dim'>" + (e.t1 ? "out " : "") + day(e.x) + "</span>" : "&ndash;") + "</td><td class='num " + cls(e.ret) + "'>" + pc(e.ret) + "</td><td class='num'>" + pc(e.ben) + "</td><td class='num " + cls(l) + "'>" + pp(l) + "</td><td>" + okTag(e) + (e.hit ? " <span class='pm-dim'>" + (e.hit[0] === "stop" ? "hit its stop " : "hit its target ") + day(e.hit[1]) + "</span>" : "") + "</td></tr>";
    });
    return h + "</table></div>" + (L.length > limit ? "<button type='button' class='pm-btn' data-ls-more>Show more (" + (L.length - limit).toLocaleString("en-US") + " left)</button>" : "");
  }
  function bestWorstHtml(calls, names) {
    var g = calls.filter(function (e) { return lead(e) != null; }).sort(function (a, b) { return lead(b) - lead(a); });
    if (g.length < 2) return "<div class='pm-empty'>The best and the worst calls show side by side here once there are results. Nothing that fails is dropped from the record.</div>";
    var k = Math.min(10, Math.floor(g.length / 2)), mx = Math.max(Math.abs(lead(g[0])), Math.abs(lead(g[g.length - 1])), 0.0001);
    var col = function (t, L) { return "<div class='ls-panel'><h3>" + t + "</h3>" + L.map(function (e) { var l = lead(e); return "<div class='ls-bw' data-ls-find='" + esc(e.k) + "'><span class='ls-an'><b>" + esc(e.k) + "</b> <span class='pm-dim'>" + (e.s === "sell" ? "sell, " : "") + esc(names[e.q] || e.q) + "</span></span><span class='ls-tt'><i style='width:" + (100 * Math.abs(l) / mx).toFixed(1) + "%;background:" + (l >= 0 ? COL.up : COL.down) + "'></i></span><span class='ls-tv " + cls(l) + "'>" + pp(l) + "</span></div>"; }).join("") + "</div>"; };
    return "<div class='pm-grid2'>" + col("Best calls so far", g.slice(0, k)) + col("Worst calls so far", g.slice(-k).reverse()) + "</div>";
  }

  /* ---------------------------------------------------------------- the log, the older signals, the method */
  function fixHtml(d) {
    var L = d.corrections || []; if (!L.length) return "";
    return "<div class='pm-status'><b>Corrections to the record.</b> The calls below were logged from readings that turned out to be wrong. They stay in the log as they were written. A call its engine dropped before its first close never started, so it has no result.</div>" +
      "<ul class='pm-list'>" + L.map(function (c) { return "<li><b>" + day(c.day) + " entry, found " + day(c.found) + ":</b> " + esc(c.text) + " <span class='pm-dim'>Lists: " + (c.lists || []).map(esc).join(", ") + ". " + plural(c.calls || 0, "call") + ", " + Number(c.withdrawn || 0).toLocaleString("en-US") + " withdrawn before the first close.</span></li>"; }).join("") + "</ul>";
  }
  function logHtml(d) {
    var L = d.log || {}, h = "<div class='pm-status'>" + (L.ok ? "<b class='pos'>Unbroken.</b> " : "<b class='neg'>Broken at " + esc(L.broken_at) + ".</b> ") + plural(L.total || 0, "log entry") + ", each written once and carrying the fingerprint of the one before, so a changed call would show here.</div>";
    h += "<div class='pm-scroll' style='margin-top:10px'><table class='pm-tbl'><tr><th>Entry</th><th>Written (UTC)</th><th class='num'>Calls</th><th>Fingerprint</th></tr>" + (L.parts || []).slice(0, 14).map(function (p) { return "<tr><td class='nm'>" + esc(p.id) + "</td><td>" + esc(String(p.t || "").slice(0, 16).replace("T", " ")) + "</td><td class='num'>" + Number(p.n || 0).toLocaleString("en-US") + "</td><td class='pm-dim' style='font-family:var(--mono)'>" + esc(String(p.sha || "").slice(0, 20)) + "</td></tr>"; }).join("") + "</table></div>";
    var bad = (d.sources || []).filter(function (s) { return s.status !== "read" && s.status !== "empty"; });
    if (bad.length) h += "<p class='pm-note'><b>Not read in the last run:</b> " + bad.map(function (s) { return esc(s.name) + " (" + esc(s.status) + ")"; }).join(", ") + ". Their open calls stay as they were.</p>";
    return h;
  }
  function changesHtml(d, names) {
    var first = (d.log || {}).total === 1;
    var c = function (t, L, n) { return "<div class='ls-panel'><h3>" + t + " <span class='pm-dim'>" + Number(n || 0).toLocaleString("en-US") + "</span></h3>" + (L.length ? "<div class='pm-chips'>" + L.slice(0, 60).map(function (e) { return "<span class='pm-chip " + (e.s === "sell" ? "neg" : "pos") + "' data-ls-find='" + esc(e.k) + "' title='" + esc((names[e.q] || e.q) + (e.n ? ": " + e.n : "")) + "'>" + esc(e.k) + "</span>"; }).join("") + "</div>" : "<p class='pm-note'>" + "None." + "</p>") + "</div>"; };
    if (first && !d.opened_n) return "<p class='pm-note'>This is the first entry, so all " + Number((d.counts || {}).calls || 0).toLocaleString("en-US") + " calls are new. From the next entry on, what each list added and dropped shows here.</p>";
    return "<div class='pm-grid2'>" + c("New calls in the last log", d.opened || [], d.opened_n) + c("Dropped in the last log", d.closed || [], d.closed_n) + "</div>";
  }
  function olderHtml(o) {
    if (!o || !(o.best || []).length) return "<div class='pm-empty'>The older record was not read.</div>";
    var all = o.best.concat(o.worst || []), mx = Math.max.apply(null, all.map(function (r) { return Math.abs(r.lead); }));
    var nm = function (id) { return String(id).replace(/^eng:/, "").replace(/[_-]+/g, " "); };
    var R = function (r) { return "<div class='ls-bw' title='" + esc(r.signals + " signals" + (r.first ? ", " + r.first + " to " + r.last : "") + (r.weeks ? ", " + r.weeks + " different weeks" : "")) + "'><span class='ls-an'>" + esc(nm(r.id)) + " <span class='pm-dim'>" + Number(r.signals).toLocaleString("en-US") + "</span></span><span class='ls-tt'><i style='width:" + (100 * Math.abs(r.lead) / mx).toFixed(1) + "%;background:" + (r.lead >= 0 ? COL.up : COL.down) + "'></i></span><span class='ls-tv " + (r.lead >= 0 ? "pos" : "neg") + "'>" + sgn(r.lead) + Math.abs(r.lead).toFixed(1) + " pts</span></div>"; };
    var zero = "<div class='ls-bw bench'><span class='ls-an'>S&amp;P 500</span><span class='ls-tt'></span><span class='ls-tv'>0.0 pts</span></div>";
    return "<p class='pm-note'>These are older engine signals graded on real calls since March, not the picks above. <b>" + o.beat + " of " + o.types + "</b> kinds did better than the S&amp;P 500 on average. Many are only weeks old and their windows overlap, so read them as a hint.</p><div class='pm-grid2'><div class='ls-panel'><h3>Best</h3>" + zero + o.best.map(R).join("") + "</div><div class='ls-panel'><h3>Worst</h3>" + zero + (o.worst || []).map(R).join("") + "</div></div>" +
      "<p class='pm-note'>All of them, with every window: <a href='/signal-scorecard.html'>signal scorecard</a>.</p>";
  }
  function methodHtml(d) {
    var li = ["Once a day before the US market opens, the engine reads each list as its own engine published it and writes it down with the date and the price. That entry is never rewritten.",
      "A call starts at the first US close after it was logged, not at the price it was logged at, so nobody gets a price that was already gone.",
      "It ends at the first close after its engine drops or flips it. While a list can't be read, its calls stay open.",
      "Every call is compared with the S&amp;P 500 over exactly the same closes, dividends included on both sides. A call on the S&amp;P 500 itself is compared with Treasury bills.",
      "A buy is right when it beats the S&amp;P 500. A sell is right when the name does worse than it. The results a week, a month, three months, six months and a year after each call are kept as first graded.",
      "Following a list means equal parts of every open call, rebalanced daily, and Treasury bills when it is empty. A timing signal holds its own share of the S&amp;P 500. Trading costs are not counted.",
      "No verdict before 126 trading days, about six months. After that a list is called working when its lead over 5-day blocks has a t-stat of 2 or more, and not working at minus 2.",
      "Indexes, currencies and commodities are graded on the fund that tracks them, and a dollar pair on the pair itself. Heating oil, cotton, coffee and cattle use the front futures contract.",
      "The wide nets (lean buy, sell-signal watch) hold hundreds of names, so they are judged as one basket."];
    return "<ul class='pm-list'>" + li.map(function (x) { return "<li>" + x + "</li>"; }).join("") + "</ul><p class='pm-note'><b>Not covered:</b></p><ul class='pm-list'>" + (d.not_covered || []).map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("") + "</ul><p class='pm-note'>Sources: " + (d.source || []).map(function (s) { return "<a href='" + esc(s.url) + "'>" + esc(s.name) + "</a>"; }).join("; ") + "</p>";
  }
  function wideHtml(w) {
    if (!w) return "";
    if (!w.graded) return "<p class='pm-note'>" + plural(w.n || 0, "name") + " in this net, followed as one basket. The best and worst of them show here once there are results.</p>";
    var col = function (t, L) { return "<div class='ls-panel'><h3>" + t + "</h3>" + L.map(function (e) { return "<div class='ls-trow' style='grid-template-columns:1fr 90px'><span class='ls-tn'><b>" + esc(e[0]) + "</b> <span class='pm-dim'>" + esc(e[1] || "") + "</span></span><span class='ls-tv " + cls(e[3] - e[4]) + "'>" + pp(e[3] - e[4]) + "</span></div>"; }).join("") + "</div>"; };
    return "<p class='pm-note'>" + plural(w.n, "name") + " in this net, followed as one basket. Return against the S&amp;P 500 over the same closes:</p><div class='pm-grid2'>" + col("Did best", w.best || []) + col("Did worst", w.worst || []) + "</div>";
  }
  function detailHtml(d, r, calls, names, wide) {
    if (!r) return "";
    var L = calls.filter(function (e) { return e.q === r.id; }), w = r.windows || {}, s = r.stops;
    var h = "<div class='pm-det'><div class='pm-sub'>" + esc(r.family) + "</div><b style='font-size:15px'>" + esc(r.name) + "</b> " + liveTag(r.verdict) + " " + histTag(r.hist, r.hist_note) + " <a href='" + esc(r.page) + "'>open its page</a><p class='pm-note'>" + (r.text ? esc(r.text) + ". " : "") +
      (num(r.lead) ? "Following it since " + day(r.from) + " made <b>" + pc(r.ret) + "</b> against <b>" + pc(r.spx) + "</b> for the S&amp;P 500. " : "No result yet. ") + (r.graded ? r.right + " calls right, " + r.wrong + " wrong. " : "") + (s ? s.target + " hit the target, " + s.stop + " hit the stop. " : "") + (r.withdrawn ? r.withdrawn + " dropped before their first close, so never counted. " : "") + (r.hist_note ? "<br><span class='pm-dim'>History test: " + esc(r.hist_note) + "</span>" : "") + "</p>";
    var ks = Object.keys(w); if (ks.length) h += "<div class='pm-chips'>" + ks.map(function (k) { return "<span class='pm-chip " + cls(w[k].lead) + "'>" + ({ 7: "1 week", 30: "1 month", 91: "3 months", 182: "6 months", 365: "1 year" }[k]) + ": " + pp(w[k].lead) + ", " + Math.round(100 * w[k].right) + "% right of " + w[k].n + "</span>"; }).join("") + "</div>";
    if (r.kind === "book") h += "<div class='pm-chips'>" + Object.keys(r.weights || {}).sort(function (a, b) { return (b === "SPY") - (a === "SPY") || r.weights[b] - r.weights[a]; }).map(function (k) { return "<span class='pm-chip'>" + esc(k) + " " + Math.round(100 * r.weights[k]) + "%</span>"; }).join("") + "</div>";
    if (/^wide/.test(r.kind)) h += wideHtml((wide || {})[r.id]);
    if (L.length) h += callsHtml(L, names, 12, d).replace("data-ls-more", "data-ls-all='" + esc(r.id) + "'");
    return h + "</div>";
  }

  /* ---------------------------------------------------------------- mount */
  function mount(win) {
    var d = win.document, $ = function (id) { return d.getElementById(id); };
    var st = { doc: null, calls: [], raw: {}, fam: "all", sort: { k: "lead", dir: "desc" }, view: "value", pick: null, sel: null, f: { list: "all", side: "all", state: "all", q: "" }, limit: 60 };
    function get(u) { return win.fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error("HTTP " + r.status); return r.json(); }); }
    function names() { var o = {}; ((st.doc || {}).rows || []).forEach(function (r) { o[r.id] = r.name; }); return o; }
    function raceIds() {
      var R = st.doc.rows || []; if (st.pick) return st.pick;
      if (st.fam !== "all") return R.filter(function (r) { return r.family === st.fam; }).map(function (r) { return r.id; });
      return ["best_rule", "best_trades", "dec_buy", "dec_spy", "strict_fit", "pm_vmq", "opp", "theme_hot", "rb_etfs", "pb_bl_balanced"].filter(function (i) { return (st.doc.nav || {})[i]; });
    }
    function race() { drawRace($("ls-race"), st.doc, raceIds(), st.view, win); }
    function board() { $("ls-board").innerHTML = boardHtml(st.doc, st.fam, st.sort); }
    function detail() { var r = (st.doc.rows || []).filter(function (x) { return x.id === st.sel; })[0]; $("ls-detail").innerHTML = detailHtml(st.doc, r, st.calls, names(), (st.raw || {}).wide); }
    function calls() { var L = filterCalls(st.calls, st.f); $("ls-calls").innerHTML = callsHtml(L, names(), st.limit, st.doc); var wd = 0, W = (st.raw || {}).wide || {}; Object.keys(W).forEach(function (k) { wd += W[k].n || 0; }); $("ls-ncalls").textContent = L.length.toLocaleString("en-US") + " of " + st.calls.length.toLocaleString("en-US") + (wd ? ", plus " + wd.toLocaleString("en-US") + " in the two wide nets, judged as baskets" : ""); }
    function segs() { var on = function (sel, attr, v) { [].forEach.call(d.querySelectorAll(sel), function (b) { b.classList.toggle("on", b.getAttribute(attr) === v); }); }; on("[data-ls-fam]", "data-ls-fam", st.fam); on("[data-ls-view]", "data-ls-view", st.view); on("[data-ls-side]", "data-ls-side", st.f.side); on("[data-ls-state]", "data-ls-state", st.f.state); }
    function find(k) { st.f = { list: "all", side: "all", state: "all", q: k }; $("ls-q").value = k; $("ls-list").value = "all"; st.limit = 60; segs(); calls(); $("s-calls").scrollIntoView({ behavior: "smooth", block: "start" }); }
    function paint() {
      var D = st.doc; $("ls-status").innerHTML = "<b>" + esc(D.headline) + "</b> " + (D.first_close ? "Prices to " + day(D.as_of) + ", updated " : "Updated ") + esc(String(D.generated_at || "").slice(0, 16).replace("T", " ")) + " UTC.";
      $("ls-tiles").innerHTML = tilesHtml(D); $("ls-timing").innerHTML = timingHtml(D); $("ls-heat").innerHTML = heatHtml(D); $("ls-dec").innerHTML = decisionsHtml(D); $("ls-macro").innerHTML = macroHtml(D);
      $("ls-changes").innerHTML = changesHtml(D, names()); $("ls-log").innerHTML = fixHtml(D) + logHtml(D); $("ls-older").innerHTML = olderHtml(D.older); $("ls-method").innerHTML = methodHtml(D);
      var fams = FAMS.filter(function (f) { return (D.rows || []).some(function (r) { return r.family === f; }); });
      $("ls-fams").innerHTML = ["all"].concat(fams).map(function (f) { return "<button type='button' data-ls-fam='" + esc(f) + "'>" + (f === "all" ? "All" : esc(f)) + "</button>"; }).join("");
      $("ls-list").innerHTML = "<option value='all'>Every list</option>" + (D.rows || []).filter(function (r) { return r.kind === "buy" || r.kind === "sell"; }).map(function (r) { return "<option value='" + esc(r.id) + "'>" + esc(r.name) + "</option>"; }).join("");
      board(); race(); segs();
    }
    d.addEventListener("click", function (e) {
      var t = e.target.closest ? e.target.closest("[data-ls-fam],[data-ls-view],[data-ls-sort],[data-ls-side],[data-ls-state],[data-ls-more],[data-ls-all],[data-ls-find],[data-id]") : null; if (!t || !st.doc) return;
      if (e.target.closest("a")) return;
      if (t.hasAttribute("data-ls-fam")) { st.fam = t.getAttribute("data-ls-fam"); st.pick = null; segs(); board(); race(); }
      else if (t.hasAttribute("data-ls-view")) { st.view = t.getAttribute("data-ls-view"); segs(); race(); }
      else if (t.hasAttribute("data-ls-sort")) { var k = t.getAttribute("data-ls-sort"); st.sort = { k: k, dir: st.sort.k === k && st.sort.dir === "desc" ? "asc" : "desc" }; board(); }
      else if (t.hasAttribute("data-ls-side")) { st.f.side = t.getAttribute("data-ls-side"); st.limit = 60; segs(); calls(); }
      else if (t.hasAttribute("data-ls-state")) { st.f.state = t.getAttribute("data-ls-state"); st.limit = 60; segs(); calls(); }
      else if (t.hasAttribute("data-ls-more")) { st.limit += 200; calls(); }
      else if (t.hasAttribute("data-ls-all")) { st.f = { list: t.getAttribute("data-ls-all"), side: "all", state: "all", q: "" }; $("ls-list").value = st.f.list; $("ls-q").value = ""; segs(); calls(); $("s-calls").scrollIntoView({ behavior: "smooth", block: "start" }); }
      else if (t.hasAttribute("data-ls-find")) find(t.getAttribute("data-ls-find"));
      else if (t.hasAttribute("data-id")) { st.sel = t.getAttribute("data-id"); st.pick = [st.sel]; detail(); race(); $("ls-detail").scrollIntoView({ behavior: "smooth", block: "nearest" }); }
    });
    $("ls-list").addEventListener("change", function () { st.f.list = this.value; st.limit = 60; calls(); });
    $("ls-q").addEventListener("input", function () { st.f.q = this.value; st.limit = 60; calls(); });
    var rz; win.addEventListener("resize", function () { win.clearTimeout(rz); rz = win.setTimeout(function () { if (st.doc) race(); }, 200); });
    return get(DOC).then(function (D) {
      st.doc = D; paint();
      return get(CALLS).then(function (C) {
        st.raw = C; st.calls = unpack(C); calls(); $("ls-agree").innerHTML = agreeHtml(st.calls, names()); $("ls-bw").innerHTML = bestWorstHtml(st.calls, names());
        d.documentElement.setAttribute("data-ls-ready", "1");
        if (win.location && /^#s-/.test(win.location.hash || "")) { var el = $(win.location.hash.slice(1)); if (el) el.scrollIntoView(); }
      });
    }).catch(function (e) { $("ls-status").innerHTML = "The live scorecard could not be read (" + esc(e.message) + "). It is written once a day at 7:20 AM Central."; });
  }

  var api = { version: VERSION, mount: mount, tilesHtml: tilesHtml, boardHtml: boardHtml, sortRows: sortRows, series: series, timingHtml: timingHtml, agree: agree, agreeHtml: agreeHtml, heatHtml: heatHtml, weeks: weeks,
    decisionsHtml: decisionsHtml, macroHtml: macroHtml, filterCalls: filterCalls, callsHtml: callsHtml, bestWorstHtml: bestWorstHtml, logHtml: logHtml, changesHtml: changesHtml, olderHtml: olderHtml, methodHtml: methodHtml, detailHtml: detailHtml, unpack: unpack, lead: lead, day: day, saysNow: saysNow };
  root.JHLiveScorecard = api;
  if (typeof module !== "undefined" && module.exports) module.exports = api;
})(typeof window !== "undefined" ? window : this);
