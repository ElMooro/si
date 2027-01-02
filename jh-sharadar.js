/* jh-sharadar.js 1.0.0 (2026-12-24) - Khalid's Sharadar data, opened for review.
 *
 * Khalid, 2026-12-24 01:57 UTC: "Make sure you put an icon for sharadar under go so i can review its data".
 * What the bank holds (tables, dates, rows, gaps) comes from data/sharadar-coverage.json: counts only. The figures are licensed to him for
 * personal use, so prices, statements, trades and holders come only through his own sign-in (/owner-api/sharadar/..., see
 * cloudflare/workers/justhodl-data-proxy/src/sharadar-desk.js), are never stored by the browser, and nobody else is answered.
 * S&P 500 first, then its largest companies. One question at a time: Sharadar allows one call a second. */
(function (root) {
  "use strict";
  var VERSION = "1.0.0", API = "https://api.justhodl.ai/owner-api/sharadar/";
  var DASH = "\u2014", MINUS = "\u2212";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function num(x) { return typeof x === "number" && isFinite(x); }
  function sign(x) { return x > 0 ? "+" : x < 0 ? MINUS : ""; }
  function pc(x, nd) { if (!num(x)) return DASH; var v = Math.abs(x * 100), d = nd == null ? (v >= 1000 ? 0 : 1) : nd, t = v.toLocaleString("en-US", { minimumFractionDigits: d, maximumFractionDigits: d }); return (+v.toFixed(d) === 0 ? "" : sign(x)) + t + "%"; }
  function whole(x) { return num(x) ? Math.round(x).toLocaleString("en-US") : DASH; }
  function big(x) {
    if (!num(x)) return DASH;
    var a = Math.abs(x), s = x < 0 ? MINUS : "";
    if (a >= 1e12) return s + (a / 1e12).toFixed(2) + "T";
    if (a >= 1e9) return s + (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + "B";
    if (a >= 1e6) return s + (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "M";
    if (a >= 1e4) return s + Math.round(a / 1e3) + "K";
    return s + (a >= 100 ? Math.round(a).toLocaleString("en-US") : a >= 1 || a === 0 ? String(+a.toFixed(2)) : String(+a.toPrecision(3)));
  }
  function usd(x) { return num(x) ? (x < 0 ? MINUS : "") + "$" + big(Math.abs(x)) : DASH; }
  function px(x) { return num(x) ? (x < 0 ? MINUS : "") + Math.abs(x).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: Math.abs(x) < 1 ? 4 : 2 }) : DASH; }
  function mult(x) { return num(x) ? (x < 0 ? MINUS : "") + Math.abs(x).toFixed(1) : DASH; }

  /* ---------------------------------------------------------------- pure helpers (tested) */
  function yearBefore(d) { var y = +d.slice(0, 4) - 1, r = d.slice(4); if (r === "-02-29") r = "-02-28"; return y + r; }
  /* change on a year of [[day, value]...]: share, or in the line's own units (points). The day a year before, or the last one up to 10 days earlier. */
  function onYear(p, own) {
    var out = [], j = 0;
    for (var i = 0; i < p.length; i++) {
      var want = yearBefore(p[i][0]);
      while (j + 1 < p.length && p[j + 1][0] <= want) j++;
      if (p[j][0] > want) continue;
      if ((Date.parse(want) - Date.parse(p[j][0])) / 864e5 > 10) continue;
      var a = p[j][1], b = p[i][1];
      if (!num(a) || !num(b)) continue;
      if (own) out.push([p[i][0], b - a]); else if (a > 0) out.push([p[i][0], b / a - 1]);
    }
    return out;
  }
  function since(p, years) { if (!years || !p.length) return p; var e = p[p.length - 1][0], c = (+e.slice(0, 4) - years) + e.slice(4); return p.filter(function (r) { return r[0] >= c; }); }
  /* share of its own past that is below the last value */
  function rank(p) { var v = p.map(function (r) { return r[1]; }).filter(num); if (v.length < 60) return null; var x = v[v.length - 1], n = 0; v.forEach(function (y) { if (y < x) n++; }); return n / v.length; }
  function median(p) { var v = p.map(function (r) { return r[1]; }).filter(num).sort(function (a, b) { return a - b; }); return v.length ? v[Math.floor(v.length / 2)] : null; }
  /* keep the high and the low of each pixel so a long record keeps its spikes */
  function thin(p, n) {
    if (p.length <= n * 2) return p;
    var out = [], w = p.length / n;
    for (var i = 0; i < n; i++) {
      var a = Math.floor(i * w), b = Math.min(p.length, Math.floor((i + 1) * w)), lo = a, hi = a;
      for (var k = a; k < b; k++) { if (p[k][1] < p[lo][1]) lo = k; if (p[k][1] > p[hi][1]) hi = k; }
      out.push(p[Math.min(lo, hi)]); if (lo !== hi) out.push(p[Math.max(lo, hi)]);
    }
    if (out[out.length - 1] !== p[p.length - 1]) out.push(p[p.length - 1]);
    return out;
  }
  function csv(cols, rows) {
    function f(v) { if (v == null) return ""; v = String(v); if (/^[=+@]/.test(v)) v = "'" + v; return /[",\n]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v; }
    return [cols.map(f).join(",")].concat(rows.map(function (r) { return r.map(f).join(","); })).join("\n");
  }
  function sortBoard(rows, i, down) {
    var top = rows.filter(function (r) { return r[0] === "SPY"; }), rest = rows.filter(function (r) { return r[0] !== "SPY"; });
    rest = rest.map(function (r, k) { return [r, k]; }).sort(function (a, b) {
      var x = a[0][i], y = b[0][i];
      if (x == null || y == null) return x == null && y == null ? a[1] - b[1] : x == null ? 1 : -1;
      if (x === y) return a[1] - b[1];
      return (x < y ? -1 : 1) * (down ? -1 : 1);
    }).map(function (x) { return x[0]; });
    return top.concat(rest);
  }
  /* what is missing, in words */
  function gapWords(t) { var n = (t.gaps || []).length; if (!t.gap_unit) return "\u2014"; return n ? n + " " + (n === 1 ? t.gap_unit.replace(/s$/, "") : t.gap_unit) : "none"; }
  function lateWords(n) { return !num(n) ? "" : n <= 0 ? "up to date" : n === 1 ? "one trading day behind" : n + " trading days behind"; }

  function ticks(lo, hi, n) { var s = (hi - lo) / n, m = Math.pow(10, Math.floor(Math.log(s) / Math.LN10)), k = s / m, st = (k > 5 ? 10 : k > 2 ? 5 : k > 1 ? 2 : 1) * m, out = [], v = Math.ceil(lo / st) * st; for (; v <= hi + st * 1e-9; v += st) out.push(+v.toPrecision(12)); return out; }
  /* A line or bar chart over time. o: {series: [{c, name, p: [[day, v]...]}], w, h, fmt, zero, log, bars, mark} -> {svg, at(x)} */
  function draw(o) {
    var L = 58, R = 12, T = 10, B = 24, w = o.w, h = o.h, all = [], a = "9", b = "0";
    o.series.forEach(function (s) { s.p.forEach(function (r) { if (num(r[1]) && (!o.log || r[1] > 0)) { all.push(r[1]); if (r[0] < a) a = r[0]; if (r[0] > b) b = r[0]; } }); });
    if (all.length < 2 || a === b) return null;
    var lo = Infinity, hi = -Infinity; all.forEach(function (v) { if (v < lo) lo = v; if (v > hi) hi = v; });
    if (o.zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (hi === lo) { hi += Math.abs(hi) || 1; }
    var log = o.log && lo > 0, f = log ? Math.log : function (v) { return v; }, flo = f(lo), fhi = f(hi), pad = (fhi - flo) * 0.05;
    fhi += pad; if (!(o.zero && lo === 0)) flo -= pad;
    var ta = Date.parse(a), tb = Date.parse(b);
    function X(d) { return L + (Date.parse(d) - ta) / (tb - ta) * (w - L - R); }
    function Y(v) { return T + (fhi - f(v)) / (fhi - flo) * (h - T - B); }
    var g = [];
    if (log) { var p10 = Math.floor(Math.log(lo) / Math.LN10); for (; g.length < 40 && Math.pow(10, p10) <= hi; p10++) [1, 2, 5].forEach(function (m) { var v = m * Math.pow(10, p10); if (v >= lo && v <= hi) g.push(v); }); while (g.length > 7) g = g.filter(function (_, i) { return i % 2 === 0; }); if (g.length < 2) g = ticks(lo, hi, 4); }
    else g = ticks(Math.min(lo, hi), hi, 4);
    var s = "<svg viewBox='0 0 " + w + " " + h + "' width='" + w + "' height='" + h + "' role='img'>";
    g.forEach(function (v) { var y = Y(v).toFixed(1); s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + y + "' y2='" + y + "' stroke='" + (v === 0 ? "#555" : "#1c1c1c") + "'/><text x='" + (L - 6) + "' y='" + (+y + 3).toFixed(1) + "' text-anchor='end'>" + esc(o.fmt(v)) + "</text>"; });
    var ya = +a.slice(0, 4), yb = +b.slice(0, 4), span = yb - ya, room = (w - L - R) / 46, step = [1, 2, 3, 5, 10].filter(function (k) { return span / k <= room; })[0] || 10;
    if (span < 2) { var m0 = new Date(ta); for (var q = 0; q < 26; q++) { var d = new Date(Date.UTC(m0.getUTCFullYear(), m0.getUTCMonth() + 1 + q, 1)); if (+d > tb) break; if (d.getUTCMonth() % 3 === 0) { var xx = L + (+d - ta) / (tb - ta) * (w - L - R); if (xx > L + 16 && xx < w - 24) s += "<text x='" + xx.toFixed(1) + "' y='" + (h - 7) + "' text-anchor='middle'>" + d.toISOString().slice(0, 7) + "</text>"; } } }
    else for (var y4 = ya + 1; y4 <= yb; y4++) if (y4 % step === 0) { var x4 = X(y4 + "-01-01"); if (x4 > L + 14 && x4 < w - 24) s += "<text x='" + x4.toFixed(1) + "' y='" + (h - 7) + "' text-anchor='middle'>" + y4 + "</text>"; }
    if (num(o.mark) && o.mark > lo && o.mark < hi) s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(o.mark).toFixed(1) + "' y2='" + Y(o.mark).toFixed(1) + "' stroke='#7c7c7c' stroke-dasharray='5 4'/>";
    o.series.forEach(function (q) {
      var p = q.p.filter(function (r) { return num(r[1]) && (!log || r[1] > 0); });
      if (o.bars) {
        var bw = Math.max(1, Math.min(26, (w - L - R) / Math.max(p.length, 1) * 0.72)), y0 = Y(Math.max(lo, Math.min(hi, 0)));
        p.forEach(function (r) { var y = Y(r[1]); s += "<rect class='b' x='" + Math.max(L, Math.min(w - R - bw, X(r[0]) - bw / 2)).toFixed(1) + "' y='" + Math.min(y, y0).toFixed(1) + "' width='" + bw.toFixed(1) + "' height='" + Math.max(0.8, Math.abs(y - y0)).toFixed(1) + "' fill='" + (r[1] < 0 ? "#ef4444" : q.c) + "'/>"; });
      } else {
        var d = "", last = null;
        thin(p, Math.max(200, w - L - R)).forEach(function (r) { var t = Date.parse(r[0]); d += (last === null || t - last > 400 * 864e5 ? "M" : "L") + X(r[0]).toFixed(1) + " " + Y(r[1]).toFixed(1); last = t; });
        s += "<path class='now' d='" + d + "' fill='none' stroke='" + q.c + "' stroke-width='" + (q.w || 1.5) + "' stroke-linejoin='round'/>";
      }
    });
    s += "<line class='hair' x1='0' x2='0' y1='" + T + "' y2='" + (h - B) + "' stroke='#8c8c8c' visibility='hidden'/></svg>";
    function at(x) {
      var t = ta + (x - L) / (w - L - R) * (tb - ta), d = new Date(Math.max(ta, Math.min(tb, t))).toISOString().slice(0, 10), day = null;
      var v = o.series.map(function (q) { var p = q.p, i = 0, j = p.length - 1; if (!p.length) return null; while (i < j) { var m = (i + j) >> 1; if (p[m][0] < d) i = m + 1; else j = m; } if (i > 0 && Math.abs(Date.parse(p[i - 1][0]) - t) < Math.abs(Date.parse(p[i][0]) - t)) i--; if (!day) day = p[i][0]; return p[i][1]; });
      return { x: X(day || d), day: day, v: v };
    }
    return { svg: s, at: at };
  }

  /* ---------------------------------------------------------------- page */
  var PARTS = [["prices", "Price"], ["value", "Valuation"], ["fin", "Financials"], ["insiders", "Insiders"], ["funds", "Big funds"], ["holders", "Holders"], ["news", "Actions and news"]];
  var VAL = [["pe", "P/E"], ["ps", "P/S"], ["pb", "P/B"], ["evebitda", "EV/EBITDA"], ["evebit", "EV/EBIT"], ["marketcap", "Market value"]];
  /* key, name, kind: m money, r share, s shares, x plain */
  var FIN = [["revenue", "Revenue", "m"], ["netinc", "Net income", "m"], ["fcf", "Free cash flow", "m"], ["epsdil", "Earnings a share", "x"], ["grossmargin", "Gross margin", "r"], ["netmargin", "Net margin", "r"], ["roic", "Return on capital", "r"], ["debt", "Debt", "m"], ["cashneq", "Cash", "m"], ["shareswadil", "Shares", "s"], ["capex", "Capital spending", "m"], ["ebitda", "EBITDA", "m"]];
  var LINES = ["revenue", "gp", "opinc", "ebitda", "netinc", "epsdil", "ncfo", "capex", "fcf", "dps", "cashneq", "debt", "assets", "liabilities", "equity", "shareswadil", "sbcomp", "rnd", "grossmargin", "netmargin", "roe", "roic", "currentratio", "de"];
  var DIMS = [["ART", "Trailing year"], ["ARQ", "Quarter"], ["ARY", "Year"], ["MRQ", "Quarter, as restated later"]];
  var HEAD = [["t", "Company", 0], ["price", "Price", px], ["d1", "Day", pc, 1], ["ytd", "This year", pc, 1], ["y1", "On a year", pc, 1], ["y5", "Five years", pc, 1], ["mcap", "Market value", function (x) { return num(x) ? usd(x * 1e6) : DASH; }], ["pe", "P/E", mult], ["ps", "P/S", mult], ["evebitda", "EV/EBITDA", mult], ["dy", "Yield", function (x) { return num(x) && x > 0 ? (x * 100).toFixed(1) + "%" : DASH; }], ["off", "Below its high", pc]];

  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var C = null, B = null, OPEN = null, line = Promise.resolve();
    var S = { cy: false, mode: "sp", q: "", by: "mcap", down: true, lim: 100, t: "SPY", part: "prices", yr: 0, view: "price", log: false, vk: "pe", vy: false, fk: "revenue", fd: "ART", fy: false, fall: false, ny: false };
    var I = {}, HIT = {}, RAW = null, asked = 0;
    function wide(id) { var e = $(id), c = e && e.clientWidth ? e.clientWidth - 28 : 0; return c > 200 ? Math.round(c) : 1000; }
    function chart(id, o) {
      o.w = wide(id); var c = draw(o), e = $(id); if (!e) return;
      if (!c) { e.innerHTML = "<p class='sd-line'>Nothing to draw here.</p>"; delete HIT[id]; return; }
      e.innerHTML = c.svg + "<p class='sd-read' data-read='" + id + "'></p>"; HIT[id] = { c: c, o: o }; read(id, null);
    }
    function read(id, x) {
      var h = HIT[id], e = $(id); if (!h || !e) return;
      var svg = e.querySelector("svg"), hair = e.querySelector(".hair"), p = h.c.at(x == null ? h.o.w : x * h.o.w / (svg.getBoundingClientRect().width || h.o.w));
      if (hair) { hair.setAttribute("visibility", x == null ? "hidden" : "visible"); hair.setAttribute("x1", p.x); hair.setAttribute("x2", p.x); }
      e.querySelector(".sd-read").innerHTML = "<b>" + esc(h.o.month ? String(p.day).slice(0, 7) : p.day) + "</b> " + h.o.series.map(function (s, i) { return "<span><i style='background:" + s.c + "'></i>" + esc(s.name) + " <b>" + esc((h.o.say || h.o.fmt)(p.v[i])) + "</b></span>"; }).join(" ");
    }
    function chip(attr, list, on) { return list.map(function (x) { return "<button type='button' data-" + attr + "='" + esc(x[0]) + "' class='" + (String(x[0]) === String(on) ? "on" : "") + "'>" + esc(x[1]) + "</button>"; }).join(""); }
    var GAP = "<span class='sd-gap'></span>", TWO = [["0", "Level"], ["1", "Change on a year"]];

    /* ---- what the bank holds: counts, for anyone */
    function tiles() {
      var by = {}; C.tables.forEach(function (t) { by[t.code] = t; });
      var gaps = 0, rows = 0; C.tables.forEach(function (t) { gaps += (t.gaps || []).length; rows += t.rows || 0; });
      var last = C.names[C.names.length - 1] || [], p = by.SEP || {};
      $("sd-tiles").innerHTML = [["Prices up to", C.last_day || DASH, lateWords(p.late), p.late > 1 ? "warn" : "pos"], ["Tables", String(C.tables.length), big(rows) + " rows in the bank", ""],
        ["Names priced now", whole((last[1] || 0) + (last[2] || 0)), whole(last[1]) + " stocks and " + whole(last[2]) + " funds; " + whole((by.TICKERS || {}).dead) + " stocks that no longer trade are kept too", ""],
        ["Missing", gaps ? String(gaps) : "none", gaps ? "days, months or quarters without a file; see the list" : "every trading day, month and quarter is there", gaps ? "warn" : "pos"]]
        .map(function (x) { return "<div class='sd-tile'><span class='lbl'>" + esc(x[0]) + "</span><span class='big " + x[3] + "'>" + esc(x[1]) + "</span><span class='say'>" + esc(x[2]) + "</span></div>"; }).join("");
    }
    function tables() {
      $("sd-tables").innerHTML = "<thead><tr><th>Table</th><th>What it holds</th><th>From</th><th>To</th><th class='num'>Rows</th><th>Last update</th><th>Missing</th><th></th></tr></thead><tbody>" + C.tables.map(function (t) {
        var g = (t.gaps || []).length, live = t.kept === "live";
        return "<tr data-code='" + esc(t.code) + "'><td class='nm'><b>" + esc(t.title) + "</b><small>" + esc(t.code) + "</small></td><td class='what'>" + esc(t.holds) + "</td><td data-l='From'>" + esc(t.first || (live ? "asked when you look" : DASH)) + "</td><td data-l='To'>" + esc(t.last || (live ? "" : DASH)) + (num(t.late) && t.late > 1 ? "<small class='warn'>" + esc(lateWords(t.late)) + "</small>" : "") + "</td><td class='num' data-l='Rows'>" + (num(t.rows) ? whole(t.rows) : DASH) + "</td><td data-l='Last update'>" + esc(String(t.updated || "").slice(0, 10) || DASH) + (t.error ? "<small class='neg'>" + esc(t.error) + "</small>" : "") + "</td><td data-l='Missing' class='" + (g ? "warn" : "") + "'>" + esc(gapWords(t)) + (g ? "<small>" + esc(t.gaps.slice(0, 4).join(", ") + (g > 4 ? " \u2026" : "")) + "</small>" : "") + "</td><td><button type='button' class='sd-see' data-see='" + esc(t.code) + "'>See rows</button></td></tr>";
      }).join("") + "</tbody>";
    }
    function cover() {
      $("sd-cchips").innerHTML = chip("cy", TWO, S.cy ? 1 : 0);
      function line1(i) { var p = C.names.filter(function (r) { return num(r[i]); }).map(function (r) { return [r[0] + "-28", r[i]]; }); return S.cy ? onYear(p, true) : p; }
      chart("sd-names", { h: 280, month: 1, zero: true, fmt: big, say: function (v) { return (S.cy ? sign(v) : "") + whole(Math.abs(v)); }, series: [{ c: "#ff9e91", name: "stocks", p: line1(1) }, { c: "#38bdf8", name: "funds", p: line1(2) }] });
      var ys = {}; C.tables.forEach(function (t) { Object.keys(t.years || {}).forEach(function (y) { if (+y >= 1990) ys[y] = 1; }); });
      ys = Object.keys(ys).sort();
      $("sd-grid").innerHTML = "<thead><tr><th>Rows by year</th>" + ys.map(function (y) { return "<th>" + y.slice(2) + "</th>"; }).join("") + "</tr></thead><tbody>" + C.tables.filter(function (t) { return Object.keys(t.years || {}).length; }).map(function (t) {
        var mx = 1; Object.keys(t.years).forEach(function (y) { mx = Math.max(mx, t.years[y]); });
        return "<tr data-code='" + esc(t.code) + "'><td class='nm'>" + esc(t.title) + "</td>" + ys.map(function (y) { var v = t.years[y]; return "<td title='" + esc(t.title + " " + y + ": " + (num(v) ? whole(v) + " " + (t.years_are || "") : "nothing")) + "' style='" + (num(v) ? "background:rgba(255,158,145," + (0.12 + 0.78 * Math.sqrt(v / mx)).toFixed(2) + ")" : "") + "'></td>"; }).join("") + "</tr>";
      }).join("") + "</tbody>";
    }

    /* ---- his own sign-in */
    function auth() { var a = win.JustHodlPrivateArtifacts; return a && a.ready ? a.ready() : Promise.reject(new Error("the sign-in did not load")); }
    function ask(path, q) {
      var s = Object.keys(q || {}).filter(function (k) { return q[k] !== "" && q[k] != null; }).map(function (k) { return k + "=" + encodeURIComponent(q[k]); }).join("&");
      function go() {
        return auth().then(function (a) { return a.getUser() ? a.getAccessToken() : null; }).then(function (tok) {
          if (!tok) throw Object.assign(new Error("sign in"), { signin: 1 });
          return win.fetch(API + path + (s ? "?" + s : ""), { headers: { Authorization: "Bearer " + tok }, cache: "no-store" });
        }).then(function (r) { return r.json().catch(function () { return {}; }).then(function (d) { if (!r.ok) throw Object.assign(new Error(d.error || "it did not answer"), { signin: r.status === 401 ? 1 : 0, other: r.status === 403 ? 1 : 0 }); return d; }); });
      }
      var p = line.then(go, go); line = p.catch(function () {}); return p;
    }
    var LOCK = "<div class='sd-lock'><b>Sign in to see the figures.</b><span>Sharadar licenses them to you alone, so they open only in your own account. Everyone else sees only the counts.</span><button type='button' data-signin='1'>Sign in</button></div>";
    // Khalid 2026-12-25: no sign-in in the Windows app; his phone allows the computer once and the figures open by themselves.
    if ((function () { try { var d = win.jhDesktop || (win.top !== win && win.top.jhDesktop); return !!(d && typeof d.link === "function"); } catch (e) { return false; } })()) LOCK = "<div class='sd-lock'><b>Allow this computer once.</b><span>Open JustHodl on your phone and tap Allow. The figures open here by themselves after that.</span><button type='button' data-signin='1'>Show the number</button></div>";
    function shut(other) {
      OPEN = false; doc.body.setAttribute("data-sd-open", "0");
      ["sd-boardbox", "sd-onebox", "sd-rowsbox"].forEach(function (id) { $(id).hidden = true; });
      ["sd-lock1", "sd-lock2", "sd-lock3"].forEach(function (id) { $(id).innerHTML = other ? "<div class='sd-lock'><b>This data belongs to another account.</b><span>Sign out, then sign in with the owner's account.</span></div>" : LOCK; });
    }
    function open() {
      OPEN = true; ["sd-boardbox", "sd-onebox", "sd-rowsbox"].forEach(function (id) { $(id).hidden = false; });
      ["sd-lock1", "sd-lock2", "sd-lock3"].forEach(function (id) { $(id).innerHTML = ""; });
    }

    /* ---- the day's board */
    function boardRows() {
      var ix = {}; B.columns.forEach(function (c, i) { ix[c] = i; });
      var q = S.q.toUpperCase().trim(), rows = B.rows.filter(function (r) {
        if (q) return r[0].indexOf(q) === 0 || String(r[1] || "").toUpperCase().indexOf(q) >= 0;
        if (r[0] === "SPY") return true;
        return S.mode === "all" ? r[ix.kind] === "stock" : S.mode === "funds" ? r[ix.kind] === "fund" : r[ix.sp] === 1;
      });
      if (S.by !== "mcap" || !S.down) rows = sortBoard(rows, ix[S.by], S.down);
      return { rows: rows, ix: ix };
    }
    function heat(v, cap) { if (!num(v)) return ""; var a = Math.min(1, Math.abs(v) / cap) * 0.55; return "background:rgba(" + (v >= 0 ? "34,197,94," : "239,68,68,") + a.toFixed(2) + ")"; }
    var CAP = { d1: 0.05, ytd: 0.6, y1: 0.6, y5: 2 };
    function board() {
      var x = boardRows(), ix = x.ix, shown = x.rows.slice(0, S.lim);
      $("sd-bchips").innerHTML = chip("mode", [["sp", "S&P 500"], ["all", "All companies"], ["funds", "Funds"]], S.q ? "" : S.mode) + "<input class='sd-in' id='sd-q' placeholder='Find a name' value='" + esc(S.q) + "' aria-label='Find a name'>";
      $("sd-board").innerHTML = "<thead><tr>" + HEAD.map(function (h) { return "<th class='" + (h[2] ? "num" : "") + "'><button type='button' data-by='" + h[0] + "' class='" + (S.by === h[0] ? "on" : "") + "'>" + esc(h[1]) + (S.by === h[0] ? (S.down ? " \u2193" : " \u2191") : "") + "</button></th>"; }).join("") + "</tr></thead><tbody>" + shown.map(function (r) {
        return "<tr data-t='" + esc(r[0]) + "' class='" + (r[0] === "SPY" ? "bench" : "") + (r[0] === S.t ? " sel" : "") + "'>" + HEAD.map(function (h) {
          if (!h[2]) return "<td class='nm'><b>" + esc(r[0]) + "</b><small>" + esc((r[0] === "SPY" ? "S&P 500 fund" : r[1] || "") + (r[2] && r[0] !== "SPY" ? " \u00b7 " + r[2] : "")) + "</small></td>";
          var v = r[ix[h[0]]];
          return "<td class='num' data-l='" + esc(h[1]) + "' style='" + (h[3] ? heat(v, CAP[h[0]]) : "") + "'>" + esc(h[2](v)) + "</td>";
        }).join("") + "</tr>";
      }).join("") + "</tbody>";
      $("sd-bmore").innerHTML = esc("Close of " + B.day + ". " + (x.rows.length > S.lim ? "Showing " + S.lim + " of " + whole(x.rows.length) + ". " : whole(x.rows.length) + " names. ") + "Tap one for its record.") + (x.rows.length > S.lim ? " <button type='button' class='sd-see' data-more='1'>Show more</button>" : "");
    }

    /* ---- one ticker */
    function pick(t, part) {
      t = String(t || "").toUpperCase().trim(); if (!t) return;
      var fresh = t !== S.t || !I.info; S.t = t; if (part) S.part = part;
      if (fresh) I = {};
      try { win.history.replaceState(null, "", "#t=" + encodeURIComponent(t)); } catch (e) {}
      $("sd-sug").innerHTML = ""; $("sd-find").value = t;
      load("info"); load(S.part);
    }
    function load(part) {
      var t = S.t; if (I[part]) { one(); return; }
      I[part] = { wait: 1 }; one();
      ask("ticker", { t: t, part: part }).then(function (d) { if (S.t !== t) return; I[part] = d; one(); if (part === "prices") load("value"); }, function (e) { if (S.t !== t) return; if (e.signin) return shut(); I[part] = { error: e.message }; one(); });
    }
    function col(d, c) { return (d.columns || []).indexOf(c); }
    function pair(d, c, k) { var i = col(d, c), out = []; (d.rows || []).forEach(function (r) { if (num(r[i])) out.push([r[0], r[i] * (k || 1)]); }); return out; }
    function one() {
      var i = I.info || {}, d = I[S.part] || {};
      $("sd-head").innerHTML = i.error ? "<b class='neg'>" + esc(i.error) + "</b>" : i.wait || !i.t ? "Reading " + esc(S.t) + "\u2026" : "<b>" + esc(i.t) + "</b> " + esc(i.name || "") + " <span>" + esc([i.sector, i.exchange, i.sp500 ? "S&P 500 member" : null, "prices " + (i.first || "?") + " to " + (i.last || "?"), i.gone ? "no longer trades" : null].filter(Boolean).join(" \u00b7 ")) + "</span>";
      $("sd-parts").innerHTML = chip("part", PARTS, S.part);
      var box = $("sd-one");
      doc.body.setAttribute("data-sd-part", d.wait ? "wait" : d.error ? "error" : S.t + ":" + S.part);
      if (d.wait) { box.innerHTML = "<p class='sd-line'>Asking Sharadar for " + esc(S.t) + "\u2026" + (S.part === "value" ? " The first look at a name's valuations can take half a minute." : "") + "</p>"; return; }
      if (d.error) { box.innerHTML = "<p class='sd-line'>" + esc(d.error) + "</p>"; return; }
      ({ prices: prices, value: value, fin: fin, insiders: insiders, funds: funds, holders: holders, news: news })[S.part](d, box);
    }
    function none(box, words) { box.innerHTML = "<p class='sd-line'>" + esc(words) + "</p>"; }
    function shell(box, chips, id, after) { box.innerHTML = "<div class='sd-chips'>" + chips + "</div><div id='" + id + "' class='sd-big'></div>" + (after || ""); }
    var SPAN = [["1", "1 year"], ["5", "5 years"], ["10", "10 years"], ["0", "All"]];
    function prices(d, box) {
      if (!d.rows || !d.rows.length) return none(box, "Sharadar has no prices for this name.");
      var close = pair(d, "close"), adj = pair(d, "closeadj"), y = S.view === "year", p = y ? onYear(adj) : S.view === "div" ? adj : close;
      shell(box, chip("view", [["price", "Price"], ["div", "With dividends"], ["year", "Change on a year"]], S.view) + GAP + chip("yr", SPAN, S.yr) + (y ? "" : GAP + chip("log", [["1", "Even percent scale"]], S.log ? 1 : 0)), "sd-c1", "<p id='sd-osay' class='sd-line'></p><div id='sd-c2' class='sd-big sd-small'></div><p class='sd-line'><button type='button' class='sd-see' data-csv='part'>Save as a file</button></p>");
      chart("sd-c1", { h: 320, zero: y, log: S.log && !y, fmt: y ? function (v) { return pc(v, 0); } : big, say: y ? pc : px, series: [{ c: "#ff9e91", name: y ? "on a year, dividends included" : S.view === "div" ? "with dividends put back" : "close", p: since(p, S.yr) }] });
      chart("sd-c2", { h: 110, zero: true, bars: 0, fmt: big, say: big, series: [{ c: "#5b6b7a", name: "shares traded", w: 1, p: since(pair(d, "volume"), S.yr) }] });
      var a = adj[adj.length - 1], yr = onYear(adj), n = adj.length, years = (Date.parse(a[0]) - Date.parse(adj[0][0])) / 31557600000;
      $("sd-osay").textContent = whole(n) + " trading days, " + adj[0][0] + " to " + a[0] + ". On a year: " + pc(yr.length ? yr[yr.length - 1][1] : null) + "." + (years > 2 && adj[0][1] > 0 ? " A year on average since the start, dividends included: " + pc(Math.pow(a[1] / adj[0][1], 1 / years) - 1) + "." : "");
    }
    function value(d, box) {
      if (!d.rows || !d.rows.length) return none(box, "Valuation is kept for companies, not for funds.");
      var m = S.vk === "marketcap", all = pair(d, S.vk, m ? 1e6 : 1).filter(function (r) { return m || (r[1] > 0 && r[1] < 1000); }), nm = VAL.filter(function (v) { return v[0] === S.vk; })[0][1], p = S.vy ? onYear(all) : all;
      shell(box, chip("vk", VAL, S.vk) + GAP + chip("vy", TWO, S.vy ? 1 : 0) + GAP + chip("yr", SPAN, S.yr), "sd-c1", "<p id='sd-osay' class='sd-line'></p><p class='sd-line'><button type='button' class='sd-see' data-csv='part'>Save as a file</button></p>");
      if (all.length < 2) { $("sd-c1").innerHTML = "<p class='sd-line'>No positive " + esc(nm) + " on record: the company has not earned a profit on this measure.</p>"; return; }
      var md = median(all), rk = rank(all), x = all[all.length - 1], raw = pair(d, S.vk, m ? 1e6 : 1), e = raw[raw.length - 1], yr = onYear(all), now = yr.length && yr[yr.length - 1][0] === e[0] ? yr[yr.length - 1][1] : null;
      chart("sd-c1", { h: 320, zero: S.vy, mark: S.vy || m ? null : md, fmt: S.vy ? function (v) { return pc(v, 0); } : m ? usd : big, say: S.vy ? pc : m ? usd : mult, series: [{ c: "#ff9e91", name: nm, p: since(p, S.yr) }] });
      $("sd-osay").textContent = nm + " " + (m ? usd(e[1]) : e[1] > 0 ? mult(e[1]) : "below zero") + " on " + e[0] + (num(now) ? ", " + pc(now) + " on a year" : "") + "." + (m ? "" : " The middle of its record since " + all[0][0].slice(0, 4) + " is " + mult(md) + " (dashed line)" + (e[1] > 0 && num(rk) && x[0] === e[0] ? "; today is higher than " + Math.round(rk * 100) + "% of it." : "."));
    }
    function finFmt(k) { return k === "m" ? usd : k === "r" ? function (x) { return num(x) ? (x < 0 ? MINUS : "") + Math.abs(x * 100).toFixed(1) + "%" : DASH; } : k === "s" ? big : px; }
    var KIND = {}; FIN.forEach(function (f) { KIND[f[0]] = f[2]; });
    ["gp", "opinc", "ncfo", "assets", "liabilities", "equity", "sbcomp", "rnd"].forEach(function (k) { KIND[k] = "m"; }); KIND.roe = "r"; KIND.currentratio = KIND.de = KIND.dps = "x";
    function fin(d, box) {
      var dims = d.dims || {}, have = DIMS.filter(function (x) { return (dims[x[0]] || []).length; });
      if (!have.length) return none(box, "Sharadar has no financial statements for this name.");
      if (!dims[S.fd]) S.fd = have[0][0];
      var rows = dims[S.fd], f = FIN.filter(function (x) { return x[0] === S.fk; })[0], i = col(d, S.fk), own = f[2] === "r", p = [];
      rows.forEach(function (r) { if (num(r[i])) p.push([String(r[0]).slice(0, 10), r[i]]); });
      var seen = {}, uniq = []; p.forEach(function (r) { if (seen[r[0]] != null) uniq[seen[r[0]]] = r; else { seen[r[0]] = uniq.length; uniq.push(r); } }); p = uniq;
      var q = S.fy ? onYear(p, own) : p, fm = finFmt(f[2]);
      shell(box, chip("fk", FIN, S.fk) + GAP + chip("fd", have, S.fd) + GAP + chip("fy", TWO, S.fy ? 1 : 0), "sd-c1", "<p class='sd-line' id='sd-osay'></p><div class='sd-scroll'><table class='sd-tbl sd-wide' id='sd-ftab'></table></div><p class='sd-line'><button type='button' class='sd-see' data-fall='1'>" + (S.fall ? "Show the main lines" : "Show every column Sharadar sends") + "</button> <button type='button' class='sd-see' data-csv='part'>Save as a file</button></p>");
      chart("sd-c1", { h: 300, zero: true, bars: 1, fmt: S.fy ? function (v) { return own ? (v * 100).toFixed(0) + " pts" : pc(v, 0); } : f[2] === "r" ? function (v) { return Math.round(v * 100) + "%"; } : f[2] === "m" ? usd : big, say: S.fy ? function (v) { return own ? sign(v) + Math.abs(v * 100).toFixed(1) + " pts" : pc(v); } : fm, series: [{ c: S.fy ? "#22c55e" : "#ff9e91", name: f[1], p: q }] });
      $("sd-osay").textContent = rows.length + " reports, " + String(rows[0][0]).slice(0, 10) + " to " + String(rows[rows.length - 1][0]).slice(0, 10) + (S.fd.charAt(0) === "A" ? ", as first reported and never changed after the fact." : ", as the company restated them later.");
      var last = rows.slice(-8).reverse(), keys = S.fall ? d.columns.slice(4) : LINES.filter(function (k) { return col(d, k) >= 0; }), g = {};
      FIN.forEach(function (x) { g[x[0]] = x[1]; });
      var more = { gp: "Gross profit", opinc: "Operating income", ncfo: "Cash from operations", dps: "Dividends a share", assets: "Assets", liabilities: "Liabilities", equity: "Equity", sbcomp: "Paid in shares", rnd: "Research and development", roe: "Return on equity", currentratio: "Current ratio", de: "Debt to equity" };
      $("sd-ftab").innerHTML = "<thead><tr><th>Period</th>" + last.map(function (r) { return "<th class='num'>" + esc(String(r[0]).slice(0, 7)) + "<small>out " + esc(String(r[1]).slice(0, 10)) + "</small></th>"; }).join("") + "</tr></thead><tbody>" + keys.map(function (k) { var c = col(d, k), F = KIND[k] ? finFmt(KIND[k]) : big; return "<tr><td class='nm'>" + esc(g[k] || more[k] || k) + "</td>" + last.map(function (r) { return "<td class='num'>" + esc(F(r[c])) + "</td>"; }).join("") + "</tr>"; }).join("") + "</tbody>";
    }
    function insiders(d, box) {
      if (!d.total) return none(box, "No insider trades on record for this name.");
      var m = d.months || [], buy = m.map(function (r) { return [r[0] + "-15", r[1]]; }), sell = m.map(function (r) { return [r[0] + "-15", -r[2]]; });
      shell(box, "<span class='sd-key'><i style='background:#22c55e'></i>people buying on the open market</span><span class='sd-key'><i style='background:#ef4444'></i>people selling, by month filed</span>", "sd-c1", "<p class='sd-line' id='sd-osay'></p><div class='sd-scroll'><table class='sd-tbl' id='sd-itab'></table></div>");
      if (m.length > 1) chart("sd-c1", { h: 240, month: 1, zero: true, bars: 1, fmt: function (v) { return String(Math.abs(v)); }, say: function (v) { return num(v) ? String(Math.abs(v)) : "0"; }, series: [{ c: "#22c55e", name: "buying", p: buy }, { c: "#ef4444", name: "selling", p: sell }] });
      else $("sd-c1").innerHTML = "<p class='sd-line'>No open-market buying or selling on record.</p>";
      var y = (d.columns || []) && m.length ? m[m.length - 1][0] : "", from = y ? (+y.slice(0, 4) - 1) + y.slice(4) : "", b = 0, s = 0; m.forEach(function (r) { if (r[0] > from) { b += r[3]; s += r[4]; } });
      $("sd-osay").textContent = whole(d.total) + " filings since " + d.first + ". In the last year of trades: " + usd(b) + " bought and " + usd(s) + " sold on the open market.";
      $("sd-itab").innerHTML = "<thead><tr><th>Who</th><th>Filed</th><th>Did what</th><th class='num'>Shares</th><th class='num'>Price</th><th class='num'>Value</th><th class='num'>Holds after</th></tr></thead><tbody>" + d.rows.slice(0, 40).map(function (r) { return "<tr><td class='nm'><b>" + esc(r[2]) + "</b><small>" + esc(r[3] || "") + "</small></td><td data-l='Filed'>" + esc(r[0]) + "</td><td data-l='Did what' class='" + (r[4] === "bought" ? "pos" : r[4] === "sold" ? "neg" : "") + "'>" + esc(r[4]) + "</td><td class='num' data-l='Shares'>" + whole(r[5]) + "</td><td class='num' data-l='Price'>" + (r[6] ? px(r[6]) : DASH) + "</td><td class='num' data-l='Value'>" + usd(r[7]) + "</td><td class='num' data-l='Holds after'>" + whole(r[8]) + "</td></tr>"; }).join("") + "</tbody>";
    }
    function funds(d, box) {
      if (!d.rows || d.rows.length < 2) return none(box, "Big funds do not report this name.");
      var h = pair(d, "holders"), s = pair(d, "shares"), v = pair(d, "value", 1e6), l = d.rows[d.rows.length - 1], yh = onYear(h);
      shell(box, chip("ny", TWO, S.ny ? 1 : 0), "sd-c1", "<p class='sd-line' id='sd-osay'></p><div id='sd-c2' class='sd-big'></div><div class='sd-scroll'><table class='sd-tbl' id='sd-qtab'></table></div>");
      chart("sd-c1", { h: 260, zero: S.ny, fmt: S.ny ? function (x) { return pc(x, 0); } : big, say: S.ny ? pc : whole, series: [{ c: "#ff9e91", name: "big funds holding it", p: S.ny ? yh : h }] });
      chart("sd-c2", { h: 220, zero: true, bars: 1, fmt: S.ny ? function (x) { return pc(x, 0); } : usd, say: S.ny ? pc : usd, series: [{ c: "#38bdf8", name: "value they hold", p: S.ny ? onYear(v) : v }] });
      $("sd-osay").textContent = whole(l[1]) + " big funds held it at " + l[0] + " (" + pc(yh.length ? yh[yh.length - 1][1] : null) + " on a year). More funds file every year, so a slow rise is normal.";
      $("sd-qtab").innerHTML = "<thead><tr><th>Quarter</th><th class='num'>Funds</th><th class='num'>Value</th><th class='num'>Puts</th><th class='num'>Calls</th></tr></thead><tbody>" + d.rows.slice(-12).reverse().map(function (r) { return "<tr><td class='nm'><b>" + esc(r[0]) + "</b></td><td class='num' data-l='Funds'>" + whole(r[1]) + "</td><td class='num' data-l='Value'>" + usd(num(r[3]) ? r[3] * 1e6 : null) + "</td><td class='num' data-l='Puts'>" + usd(num(r[4]) ? r[4] * 1e6 : null) + "</td><td class='num' data-l='Calls'>" + usd(num(r[5]) ? r[5] * 1e6 : null) + "</td></tr>"; }).join("") + "</tbody>";
    }
    function chg(x) { return x === "new" ? "<span class='pos'>new</span>" : num(x) ? "<span class='" + (x > 0.005 ? "pos" : x < -0.005 ? "neg" : "") + "'>" + esc(pc(x)) + "</span>" : DASH; }
    function holders(d, box) {
      if (!d.rows || !d.rows.length) return none(box, "Big funds do not report this name.");
      var mx = d.rows[0][2] || 1;
      box.innerHTML = "<p class='sd-line'>" + esc(whole(d.n) + " big funds held it at " + d.quarter + ", " + whole(d.n_year) + " a year before. Largest first; a change is in shares, splits set aside, and only for funds that filed both times.") + "</p><div class='sd-scroll'><table class='sd-tbl' id='sd-htab'><thead><tr><th>Fund</th><th class='num'>Value</th><th class='num'>Shares</th><th class='num'>On the quarter</th><th class='num'>On a year</th></tr></thead><tbody>" + d.rows.slice(0, 40).map(function (r) { return "<tr><td class='nm'><b>" + esc(r[0]) + "</b><span class='sd-bar' style='width:" + Math.max(1, r[2] / mx * 100).toFixed(1) + "%'></span></td><td class='num' data-l='Value'>" + usd(r[2]) + "</td><td class='num' data-l='Shares'>" + big(r[1]) + "</td><td class='num' data-l='On the quarter'>" + chg(r[3]) + "</td><td class='num' data-l='On a year'>" + chg(r[4]) + "</td></tr>"; }).join("") + "</tbody></table></div>" + ((d.sold_out || []).length ? "<p class='sd-line'><b>Sold out in the quarter:</b> " + d.sold_out.slice(0, 12).map(function (r) { return esc(r[0]) + " (" + usd(r[2]) + ")"; }).join(", ") + "</p>" : "");
    }
    function news(d, box) {
      if (!d.rows || !d.rows.length) return none(box, "Nothing on record for this name.");
      box.innerHTML = "<div class='sd-scroll'><table class='sd-tbl' id='sd-ntab'><thead><tr><th>Day</th><th>What happened</th><th class='num'>Value</th><th>Other side</th></tr></thead><tbody>" + d.rows.slice(0, 150).map(function (r) { return "<tr><td class='nm'><b>" + esc(r[0]) + "</b><small>" + (r[1] === "action" ? "company action" : "filed with the SEC") + "</small></td><td class='what'>" + esc(r[2]) + "</td><td class='num' data-l='Value'>" + (num(r[3]) ? big(r[3]) : DASH) + "</td><td data-l='Other side'>" + esc(r[5] || r[4] || DASH) + "</td></tr>"; }).join("") + "</tbody></table></div><p class='sd-line'>" + esc(d.rows.length > 150 ? "The latest 150 of " + whole(d.rows.length) + "." : whole(d.rows.length) + " in all.") + "</p>";
    }

    /* ---- raw rows */
    function rowsForm() {
      $("sd-form").innerHTML = "<select id='sd-rt' class='sd-in' aria-label='Table'>" + C.tables.map(function (t) { return "<option value='" + esc(t.code) + "'>" + esc(t.title + " (" + t.code + ")") + "</option>"; }).join("") + "</select><input id='sd-rk' class='sd-in' placeholder='Ticker' aria-label='Ticker'><label>from <input id='sd-ra' class='sd-in' type='date'></label><label>to <input id='sd-rb' class='sd-in' type='date'></label><button type='button' class='sd-go' data-rows='1'>Show rows</button>";
    }
    function rows(code) {
      if (code) { $("sd-rt").value = code; $("sd-rk").value = code === "SF3" ? S.t : ""; $("sd-ra").value = ""; $("sd-rb").value = ""; }
      var n = ++asked, q = { table: $("sd-rt").value, t: $("sd-rk").value.toUpperCase().trim(), from: $("sd-ra").value, to: $("sd-rb").value, limit: 500 };
      $("sd-rsay").textContent = "Asking Sharadar\u2026"; $("sd-raw").innerHTML = "";
      ask("rows", q).then(function (d) {
        if (n !== asked) return; RAW = d;
        var a = d.asked || {};
        $("sd-rsay").innerHTML = esc((d.rows.length < d.of ? "The first " + whole(d.rows.length) + " of " + whole(d.of) : whole(d.of)) + (d.of === 1 ? " row" : " rows") + (d.full ? " (Sharadar sends 10,000 at most: narrow the days to see the rest)" : "") + (a.from ? ", " + a.from + (a.to && a.to !== a.from ? " to " + a.to : "") : "") + ", newest first. Touch a column name for what it means. ") + "<button type='button' class='sd-see' data-csv='raw'>Save as a file</button>";
        var g = d.guide || {};
        $("sd-raw").innerHTML = "<thead><tr>" + d.columns.map(function (c) { var x = g[c]; return "<th title='" + esc(x ? x[0] + ": " + (x[1] || "") + (x[2] ? " (" + x[2] + ")" : "") : c) + "'>" + esc(c) + "</th>"; }).join("") + "</tr></thead><tbody>" + d.rows.slice(0, 200).map(function (r) { return "<tr>" + r.map(function (v) { return "<td class='" + (num(v) ? "num" : "") + "'>" + esc(v == null ? "" : num(v) ? v.toLocaleString("en-US", { maximumFractionDigits: 4, useGrouping: Math.abs(v) >= 10000 }) : String(v).slice(0, 90)) + "</td>"; }).join("") + "</tr>"; }).join("") + "</tbody>";
        doc.body.setAttribute("data-sd-rows", d.table);
      }, function (e) { if (n !== asked) return; if (e.signin) return shut(); $("sd-rsay").textContent = e.message.charAt(0).toUpperCase() + e.message.slice(1) + (/[.!?]$/.test(e.message) ? "" : "."); });
    }
    function save(kind) {
      var d = kind === "raw" ? RAW : I[S.part], name = kind === "raw" ? "sharadar-" + (d || {}).table : "sharadar-" + S.t + "-" + S.part;
      if (!d) return;
      var text = csv(d.columns, d.dims ? d.dims[S.fd] : d.rows), a = doc.createElement("a");
      a.href = win.URL.createObjectURL(new win.Blob([text], { type: "text/csv" })); a.download = name + ".csv"; doc.body.appendChild(a); a.click(); a.remove();
    }

    /* ---- events */
    var typing = 0;
    function to(id) { var s = $(id); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: "smooth", block: "start" }); }
    doc.addEventListener("click", function (e) {
      var t = e.target.closest ? e.target.closest("[data-signin],[data-cy],[data-see],[data-mode],[data-by],[data-more],[data-part],[data-view],[data-yr],[data-log],[data-vk],[data-vy],[data-fk],[data-fd],[data-fy],[data-fall],[data-ny],[data-csv],[data-rows],#sd-board tr[data-t],#sd-sug [data-t]") : null;
      if (!t || !C) return;
      function g(a) { return t.getAttribute("data-" + a); }
      function has(a) { return t.hasAttribute("data-" + a); }
      if (has("signin")) auth().then(function (a) { a.openSignIn(); });
      else if (has("cy")) { S.cy = g("cy") === "1"; cover(); }
      else if (has("see")) { to("s-rows"); if (OPEN) rows(g("see")); }
      else if (has("mode")) { S.mode = g("mode"); S.q = ""; S.lim = 100; board(); }
      else if (has("by")) { var b = g("by"), k = b === "off" ? "off" : b; if (S.by === k) S.down = !S.down; else { S.by = k; S.down = k !== "t"; } board(); }
      else if (has("more")) { S.lim += 200; board(); }
      else if (has("part")) { S.part = g("part"); load(S.part); }
      else if (has("view")) { S.view = g("view"); one(); }
      else if (has("yr")) { S.yr = +g("yr"); one(); }
      else if (has("log")) { S.log = !S.log; one(); }
      else if (has("vk")) { S.vk = g("vk"); one(); }
      else if (has("vy")) { S.vy = g("vy") === "1"; one(); }
      else if (has("fk")) { S.fk = g("fk"); one(); }
      else if (has("fd")) { S.fd = g("fd"); one(); }
      else if (has("fy")) { S.fy = g("fy") === "1"; one(); }
      else if (has("fall")) { S.fall = !S.fall; one(); }
      else if (has("ny")) { S.ny = g("ny") === "1"; one(); }
      else if (has("csv")) save(g("csv"));
      else if (has("rows")) rows();
      else if (has("t")) { var was = !t.closest("#sd-sug"); pick(g("t")); if (was) { board(); to("s-one"); } }
    });
    doc.addEventListener("input", function (e) {
      var id = e.target && e.target.id;
      if (id === "sd-q" && B) { S.q = e.target.value; S.lim = 100; var at = e.target.selectionStart; board(); var x = $("sd-q"); x.focus(); try { x.setSelectionRange(at, at); } catch (_) {} }
      if (id === "sd-find" && OPEN) {
        win.clearTimeout(typing); var q = e.target.value.trim();
        typing = win.setTimeout(function () { if (!q) { $("sd-sug").innerHTML = ""; return; } ask("find", { q: q.replace(/[^\w .&'\-]/g, "").slice(0, 40) }).then(function (d) { if ($("sd-find").value.trim() !== q) return; $("sd-sug").innerHTML = d.rows.slice(0, 10).map(function (r) { return "<button type='button' data-t='" + esc(r.t) + "'><b>" + esc(r.t) + "</b> " + esc(r.name || "") + (r.gone ? " <small>until " + esc(String(r.last || "").slice(0, 7)) + "</small>" : r.kind === "fund" ? " <small>fund</small>" : "") + "</button>"; }).join("") || "<small>No such name.</small>"; }, function () {}); }, 250);
      }
    });
    doc.addEventListener("keydown", function (e) { if (e.key !== "Enter" || !OPEN) return; var id = e.target && e.target.id; if (id === "sd-find") pick(e.target.value); else if (id === "sd-rk") rows(); });
    ["mousemove", "touchmove", "touchstart"].forEach(function (ev) { doc.addEventListener(ev, function (e) { var h = e.target.closest ? e.target.closest(".sd-big") : null; if (!h || !HIT[h.id]) return; var svg = h.querySelector("svg"), pt = e.touches ? e.touches[0] : e; if (svg && pt) read(h.id, pt.clientX - svg.getBoundingClientRect().left); }, { passive: true }); });
    doc.addEventListener("mouseout", function (e) { var h = e.target.closest ? e.target.closest(".sd-big") : null; if (h && HIT[h.id] && !(e.relatedTarget && h.contains(e.relatedTarget))) read(h.id, null); });
    var rz = 0, rw = win.innerWidth;
    if (win.addEventListener) win.addEventListener("resize", function () { if (!C || win.innerWidth === rw) return; rw = win.innerWidth; win.clearTimeout(rz); rz = win.setTimeout(function () { cover(); if (OPEN) one(); }, 200); });

    function begin() {
      ask("board").then(function (d) {
        var hi = d.columns.indexOf("hi"), pr = d.columns.indexOf("price");
        d.columns = d.columns.concat("off"); d.rows.forEach(function (r) { r.push(num(r[hi]) && r[hi] > 0 && num(r[pr]) ? Math.min(0, r[pr] / r[hi] - 1) : null); });
        B = d; open(); board(); rowsForm(); doc.body.setAttribute("data-sd-open", "1");
        var h = /(?:^|[#&])t=([^&]+)/.exec(win.location.hash || ""), s = /(?:^|[#&])rows=([A-Z0-9]+)/.exec(win.location.hash || "");
        pick(h ? decodeURIComponent(h[1]) : "SPY", "prices");
        if (s) rows(s[1]);
      }, function (e) {
        if (e.signin || e.other) return shut(e.other);
        shut(); $("sd-lock1").innerHTML = "<div class='sd-lock'><b>The figures did not open.</b><span>" + esc(e.message) + "</span></div>"; $("sd-lock2").innerHTML = $("sd-lock3").innerHTML = "";
      });
    }
    win.fetch("/data/sharadar-coverage.json", { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }).then(function (d) {
      C = d; $("sd-status").innerHTML = "<b>Your Sharadar bundle</b> \u00b7 prices up to " + esc(d.last_day) + " \u00b7 counted " + esc(String(d.generated_at).slice(0, 10)) + " \u00b7 kept in your private bank and updated every morning";
      tiles(); tables(); cover(); doc.body.setAttribute("data-sd-ready", "1"); begin();
    }).catch(function (e) { $("sd-status").textContent = "Could not read what the bank holds (" + e.message + ")."; });
  }
  var api = { VERSION: VERSION, mount: mount, onYear: onYear, since: since, rank: rank, median: median, thin: thin, csv: csv, sortBoard: sortBoard, gapWords: gapWords, lateWords: lateWords, draw: draw, big: big, pc: pc, usd: usd };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHSharadar = api;
})(typeof window !== "undefined" ? window : globalThis);
