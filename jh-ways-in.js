/* jh-ways-in.js 1.0.0 - Ways to invest (ways-in.html): type anything, see every way into it, the best one and why; and every market today.
   Reads /data/ways-in.json, /data/ways-in/t/<id>.json, /data/ways-in/one.json (justhodl-ways-in) and /data/etf-holdings/s/<T>.json.
   Khalid, 2026-12-30: "i can type in CCC and it would give me all the different etfs, stocks and ways to invest in that". */
(function (root) {
  "use strict";
  var KIND = { ETF: ["ETF", "#4da3ff"], CEF: ["Closed-end fund", "#f0a63a"], MF: ["Mutual fund", "#b18cff"], INT: ["Interval fund", "#8b93a3"], UP: ["2x or 3x", "#ff8fb1"], DOWN: ["Gains if it falls", "#ff5c6c"] };
  var TRY = ["CCC", "High yield", "Gold", "Chip makers", "Japan", "Private credit", "Uranium", "Bitcoin", "Long treasuries", "NVDA", "SpaceX", "OpenAI"];
  var FLAG = { o: ["sells options", "Sells options for income or caps the outcome, so it gives up part of the gains"], e: ["bank note", "An exchange-traded note: you also depend on the bank that issued it"], k: ["K-1 form", "Sends a K-1 tax form each spring"],
    a: ["active", "People choose what it holds, no index"], y: ["odd payout", "Its payout is so high that part of it is likely your own money coming back or a one-time payment"], t: ["ends on a date", "Pays out and closes in a set year"] };
  var SRC = { h: "the fund's own daily list", s: "its SEC filing", i: "the fund company's own rating table", m: "its bonds matched one by one to rated bond funds", n: "its stated purpose" };
  var NICK = { spacex: "SPCX", google: "GOOGL", facebook: "META", instagram: "META", youtube: "GOOGL", "tsmc": "TSM", "jp morgan": "JPM", "jpmorgan": "JPM", "berkshire": "BRK-B", "claude": "ANT", "chatgpt": null };   // names people use for a listed company
  var MON = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(" ");

  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function num(v) { return typeof v === "number" && isFinite(v); }
  function money(v) {
    if (!num(v)) return "–";
    var a = Math.abs(v), s = v < 0 ? "-" : "";
    if (a >= 1e12) return s + "$" + (a / 1e12).toFixed(2) + "T";
    if (a >= 1e9) return s + "$" + (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + "B";
    if (a >= 1e6) return s + "$" + (a / 1e6).toFixed(a >= 1e8 ? 0 : 1) + "M";
    if (a >= 1e3) return s + "$" + Math.round(a / 1e3) + "K";
    return s + "$" + Math.round(a);
  }
  function p1(v, d) { return num(v) ? v.toFixed(d == null ? 1 : d) + "%" : "–"; }
  function chg(v, d) { return num(v) ? "<span class='" + (v >= 0 ? "up" : "dn") + "'>" + (v >= 0 ? "+" : "") + v.toFixed(d == null ? 1 : d) + "%</span>" : "<span class='mut'>–</span>"; }
  function mon(s) { return s ? MON[+String(s).slice(5, 7) - 1] + " " + String(s).slice(0, 4) : ""; }
  function day(s) { return s ? MON[+s.slice(5, 7) - 1] + " " + (+s.slice(8, 10)) : ""; }
  function kindOf(r) { return r.mult > 1 ? "UP" : r.mult < 0 ? "DOWN" : r.k; }
  function objs(cols, rows) { return rows.map(function (a) { var o = {}; cols.forEach(function (c, i) { o[c] = a[i]; }); return o; }); }
  function norm(s) { return String(s || "").toLowerCase().replace(/&/g, " and ").replace(/[^a-z0-9.+ ]/g, " ").replace(/\s+/g, " ").trim(); }
  function singular(s) { return s.replace(/(ies)$/, "y").replace(/([^s])s$/, "$1"); }

  /* ------------------------------------------------------------------ what a typed word can mean, best first */
  function index(doc) {
    var ix = { things: doc.things, funds: objs(doc.fund_cols, doc.funds), stocks: objs(doc.stock_cols, doc.stocks), priv: doc.private || [], fundOf: {}, stockOf: {}, thingOf: {} };
    ix.funds.forEach(function (f) { if (!ix.fundOf[f.t]) ix.fundOf[f.t] = f; f._n = norm(f.n); });
    ix.stocks.forEach(function (s) { ix.stockOf[s.t] = s; s._n = norm(s.n); });
    ix.things.forEach(function (t) { ix.thingOf[t.id] = t; t._a = [norm(t.n)].concat((t.a || []).map(norm)); });
    ix.priv.forEach(function (p) { p._n = norm(p.n); });
    return ix;
  }
  function search(ix, text, max) {
    var raw = String(text || "").trim(), q = norm(raw), up = raw.toUpperCase().replace(/^\$/, "").replace(".", "-"), out = [], seen = {};
    if (!q) return out;
    var q1 = singular(q.replace(/\b(stocks?|funds?|etfs?|shares)\b/g, "").trim()) || q, code = /^[A-Z0-9.$\-]{1,6}$/.test(raw) && raw === raw.toUpperCase();
    function add(kind, id, name, tag, score) { var k = kind + ":" + id; if (seen[k]) return; seen[k] = 1; out.push({ kind: kind, id: id, name: name, tag: tag, score: score }); }
    ix.things.forEach(function (t) {
      var best = 0;
      t._a.forEach(function (a, i) {
        var s = a === q ? 100 : singular(a) === q1 ? 97 : a.indexOf(q1) === 0 && q1.length > 1 ? 74 - Math.min(20, a.length - q1.length) : q1.length > 2 && (" " + a).indexOf(" " + q1) >= 0 ? 60 - Math.min(20, a.length - q1.length) : 0;
        if (s && i) s -= 0.01 * i;
        if (s > best) best = s;
      });
      if (best) add("thing", t.id, t.n, t.c, best);
    });
    var st = ix.stockOf[up], fu = ix.fundOf[up], nick = NICK[q] && ix.stockOf[NICK[q]];
    if (nick) add("stock", nick.t, nick.n, "Stock " + nick.t, 99);
    if (st) add("stock", st.t, st.n, "Stock " + st.t, code ? 98 : 90);
    if (fu) add("fund", fu.t, fu.n, KIND[fu.k][0] + " " + fu.t, code ? 98.5 : 90);
    ix.priv.forEach(function (p) { var s = p._n === q ? 99 : p._n.indexOf(q) === 0 && q.length > 2 ? 80 : 0; if (s) add("private", p.n, p.n, "Private company", s); });
    if (q.length > 1) {
      ix.stocks.forEach(function (s, i) {
        var a = s.t.indexOf(up) === 0 && up.length > 1 ? 52 : 0, b = s._n.indexOf(q) === 0 ? 70 : q.length > 2 && (" " + s._n).indexOf(" " + q) > 0 ? 50 : 0, v = Math.max(a, b);
        if (v) add("stock", s.t, s.n, "Stock " + s.t, v - Math.min(9, i / 400));
      });
      var words = q.split(" ");
      ix.funds.forEach(function (f, i) {
        var a = f.t.indexOf(up) === 0 && up.length > 1 ? 45 : 0, b = q.length > 2 && words.every(function (w) { return (" " + f._n).indexOf(" " + w) >= 0; }) ? 46 : 0, v = Math.max(a, b);
        if (v) add("fund", f.t, f.n, KIND[f.k][0] + " " + f.t, v - Math.min(9, i / 800));
      });
    }
    out.sort(function (a, b) { return b.score - a.score; });
    return out.slice(0, max || 12);
  }

  /* ------------------------------------------------------------------ pictures */
  function scale(a, b, c, d) { return function (v) { return b === a ? (c + d) / 2 : c + (v - a) * (d - c) / (b - a); }; }
  function histPts(hist, mode, credit) {
    var pts = [];
    if (mode === "yoy") { for (var i = 12; i < hist.length; i++) pts.push([hist[i][0], (hist[i][1] / hist[i - 12][1] - 1) * 100]); return pts; }
    if (mode === "spread") return (credit.spread_hist || []).map(function (r) { return [r[0], r[1] / 100]; });
    if (mode === "yield") return credit.ytw_hist || [];
    return hist.map(function (r) { return [r[0], 100 * r[1] / hist[0][1]]; });
  }
  function histSvg(hist, mode, credit, narrow) {
    var W = narrow ? 350 : 640, H = narrow ? 230 : 300, L = 46, R = 10, T = 14, B = 24, s = "", pts = histPts(hist, mode, credit), line = "#22d3a5";
    if (pts.length < 3) return "<p class='wi-note'>Too short a record to draw.</p>";
    var v = pts.map(function (p) { return p[1]; }), lo = Math.min.apply(null, v), hi = Math.max.apply(null, v), log = mode === "level" && hi / Math.max(lo, 1e-9) > 3;
    if (mode === "yoy") { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (mode === "spread" || mode === "yield") lo = 0;
    var f = log ? Math.log : function (x) { return x; }, y = scale(f(lo), f(hi), H - B, T), x = scale(0, pts.length - 1, L, W - R);
    var ticks = [];
    if (log) { [1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 2000, 5000, 10000, 20000, 50000, 1e5, 1e6, 1e7].forEach(function (t) { if (t >= lo * 0.98 && t <= hi * 1.02) ticks.push(t); }); while (ticks.length > 6) ticks = ticks.filter(function (_, i) { return i % 2 === 0; }); }
    else { var st = Math.pow(10, Math.floor(Math.log10((hi - lo) / 4 || 1))), k = (hi - lo) / 4 / st; st *= k > 5 ? 10 : k > 2 ? 5 : k > 1 ? 2 : 1; for (var t = Math.ceil(lo / st) * st; t <= hi + 1e-9; t += st) ticks.push(+t.toFixed(6)); }
    ticks.forEach(function (t) { var yy = y(f(t)); s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + yy.toFixed(1) + "' y2='" + yy.toFixed(1) + "' stroke='" + (t === 0 && mode === "yoy" ? "#4a5160" : "#191c24") + "'/><text x='" + (L - 5) + "' y='" + (yy + 4).toFixed(1) + "' text-anchor='end'>" + (mode === "level" ? "$" + (t >= 1e6 ? t / 1e6 + "M" : t >= 1e3 ? t / 1e3 + "k" : t) : t + "%") + "</text>"; });
    var last = "", gap = (pts.length > 300 ? 5 : pts.length > 130 ? 2 : 1) * (narrow ? 2 : 1);
    pts.forEach(function (p, i) { var yr = p[0].slice(0, 4); if (yr !== last && p[0].slice(5, 7) === "01" && +yr % gap === 0) s += "<text x='" + x(i).toFixed(1) + "' y='" + (H - 6) + "' text-anchor='middle'>" + yr + "</text>"; last = yr; });
    if (mode === "yoy") {
      var bw = Math.max(0.8, (W - L - R) / pts.length * 0.86), y0 = y(0);
      pts.forEach(function (p, i) { var yy = y(p[1]); s += "<rect x='" + (x(i) - bw / 2).toFixed(1) + "' y='" + Math.min(yy, y0).toFixed(1) + "' width='" + bw.toFixed(2) + "' height='" + Math.max(0.6, Math.abs(yy - y0)).toFixed(1) + "' fill='" + (p[1] >= 0 ? "#2fbf71" : "#ff5c6c") + "'/>"; });
    } else {
      s += "<polyline fill='none' stroke='" + line + "' stroke-width='1.8' stroke-linejoin='round' points='" + pts.map(function (p, i) { return x(i).toFixed(1) + "," + y(f(p[1])).toFixed(1); }).join(" ") + "'/>";
      s += "<circle cx='" + x(pts.length - 1).toFixed(1) + "' cy='" + y(f(v[v.length - 1])).toFixed(1) + "' r='3.4' fill='" + line + "'/>";
    }
    return "<svg class='wi-svg' viewBox='0 0 " + W + " " + H + "' role='img' data-wi-hist='" + mode + "' data-w='" + W + "' data-first='" + pts[0][0] + "' data-last='" + pts[pts.length - 1][0] + "'>" + s + "<line class='wi-x' x1='0' x2='0' y1='" + T + "' y2='" + (H - B) + "' stroke='#fff6' visibility='hidden'/></svg>";
  }
  function mapSvg(rows, bestT, meT, thing, narrow) {
    var pts = rows.filter(function (r) { return r.mult === 1 && num(r.share) && num(r.fee); }), W = narrow ? 350 : 1160, H = narrow ? 300 : 330, L = narrow ? 36 : 50, R = narrow ? 14 : 20, T = 28, B = 40, s = "", most = narrow ? 9 : 22, big = narrow ? 13 : 22;
    if (pts.length < 2) return "";
    var hi = Math.max(1, Math.min(8, Math.max.apply(null, pts.map(function (r) { return r.fee; })))), x = function (v) { return L + Math.sqrt(Math.min(v, hi) / hi) * (W - L - R); }, y = scale(0, 100, H - B, T);
    [0, 25, 50, 75, 100].forEach(function (v) { s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + y(v) + "' y2='" + y(v) + "' stroke='#191c24'/><text x='" + (L - 6) + "' y='" + (y(v) + 4) + "' text-anchor='end'>" + v + "%</text>"; });
    (narrow ? [0.1, 0.5, 2, 8] : [0.05, 0.1, 0.25, 0.5, 1, 2, 4, 8]).forEach(function (v) { if (v <= hi) s += "<line x1='" + x(v) + "' x2='" + x(v) + "' y1='" + T + "' y2='" + (H - B) + "' stroke='#12141a'/><text x='" + x(v) + "' y='" + (H - B + 16) + "' text-anchor='middle'>" + v + "%</text>"; });
    s += "<text x='" + (W - R) + "' y='" + (H - 6) + "' text-anchor='end'>yearly cost →</text><text x='" + (L + 4) + "' y='" + (T - 14) + "'>↑ share of it that is " + esc(narrow ? "this" : thing) + "</text>";
    pts.slice().sort(function (a, b) { return (b.aum || 0) - (a.aum || 0); }).forEach(function (r) {
      var rad = Math.max(3.5, Math.min(big, Math.sqrt((r.aum || 1e6) / 1e9) * 2.4 + 3)), c = KIND[kindOf(r)][1], b = r.t && r.t === bestT, m = r.t && r.t === meT;
      s += "<circle cx='" + x(r.fee).toFixed(1) + "' cy='" + y(r.share).toFixed(1) + "' r='" + rad.toFixed(1) + "' fill='" + c + "' fill-opacity='" + (b ? 0.95 : 0.42) + "' stroke='" + (b ? "#22d3a5" : m ? "#fff" : c) + "' stroke-width='" + (b || m ? 3 : 1) + "' data-t='" + esc(r.t) + "' data-tip='" + esc((r.t ? r.t + " · " : "") + r.n + ": " + p1(r.share, 0) + " of it, " + r.fee + "% a year, " + money(r.aum)) + "'/>";
    });
    var near = pts.filter(function (r) { return r.t; }).sort(function (a, b) { return (b.t === bestT) - (a.t === bestT) || (b.t === meT) - (a.t === meT) || (b.aum || 0) - (a.aum || 0); }), boxes = [];
    near.forEach(function (r) {
      if (boxes.length > most) return;
      var rad = Math.max(3.5, Math.min(big, Math.sqrt((r.aum || 1e6) / 1e9) * 2.4 + 3)), bx = x(r.fee) + rad + 3, by = y(r.share) + 4, w = r.t.length * 7.4;
      if (bx + w > W - 2) bx = x(r.fee) - rad - 3 - w;
      if (boxes.some(function (q) { return bx < q[0] + q[2] && bx + w > q[0] && Math.abs(by - q[1]) < 12; })) return;
      boxes.push([bx, by, w]);
      s += "<text class='lb' x='" + bx.toFixed(1) + "' y='" + by.toFixed(1) + "'>" + esc(r.t) + "</text>";
    });
    return "<svg class='wi-svg' viewBox='0 0 " + W + " " + H + "' role='img' data-wi-map='" + pts.length + "'>" + s + "</svg>";
  }
  function curveSvg(curve, name) {
    var W = 1160, H = 300, L = 54, R = 12, T = 14, B = 24, s = "", sets = [["sp500", "S&P 500", "#4da3ff"], ["even", "Every market in equal parts", "#8b93a3"], ["rule", name, "#f0a63a"]].filter(function (d) { return curve[d[0]]; });
    var all = []; sets.forEach(function (d) { curve[d[0]].forEach(function (p) { all.push(p[1]); }); });
    var lo = Math.log(Math.min.apply(null, all)), hi = Math.log(Math.max.apply(null, all)), n = curve[sets[0][0]].length, x = scale(0, n - 1, L, W - R), y = scale(lo, hi, H - B, T);
    [50, 100, 200, 500, 1000, 2000, 5000].forEach(function (t) { var l = Math.log(t); if (l >= lo && l <= hi) s += "<line x1='" + L + "' x2='" + (W - R) + "' y1='" + y(l) + "' y2='" + y(l) + "' stroke='#191c24'/><text x='" + (L - 6) + "' y='" + (y(l) + 4) + "' text-anchor='end'>$" + t + "</text>"; });
    curve[sets[0][0]].forEach(function (p, i) { if (p[0].slice(5) === "01" && +p[0].slice(0, 4) % 5 === 0) s += "<text x='" + x(i) + "' y='" + (H - 6) + "' text-anchor='middle'>" + p[0].slice(0, 4) + "</text>"; if (p[0] === "2011-01") s += "<line x1='" + x(i) + "' x2='" + x(i) + "' y1='" + T + "' y2='" + (H - B) + "' stroke='#5b6270' stroke-dasharray='4 4'/><text x='" + (x(i) + 5) + "' y='" + (T + 9) + "'>chosen before, judged after</text>"; });
    sets.forEach(function (d) { s += "<polyline fill='none' stroke='" + d[2] + "' stroke-width='2' points='" + curve[d[0]].map(function (p, i) { return x(i).toFixed(1) + "," + y(Math.log(p[1])).toFixed(1); }).join(" ") + "'/>"; });
    return "<svg class='wi-svg' viewBox='0 0 " + W + " " + H + "' role='img' data-wi-curve='1'>" + s + "</svg><div class='wi-key'>" + sets.map(function (d) { return "<span><i style='background:" + d[2] + "'></i>" + esc(d[1]) + ": $100 became $" + Math.round(curve[d[0]][n - 1][1]).toLocaleString("en-US") + "</span>"; }).join("") + "</div>";
  }
  function heatColor(v, top) {
    if (!num(v)) return "#1a1d25";
    var a = Math.min(1, Math.abs(v) / top), m = 0.16 + 0.62 * a;
    return v >= 0 ? "rgba(34,160,98," + m.toFixed(2) + ")" : "rgba(222,60,80," + m.toFixed(2) + ")";
  }

  /* ------------------------------------------------------------------ words */
  function flags(r) {
    var h = (r.flags || "").split("").map(function (c) { var f = FLAG[c]; return f ? "<span class='wi-tag' data-tip='" + esc(f[1]) + "'>" + f[0] + "</span>" : ""; }).join("");
    if (num(r.borrow) && r.borrow >= 5) h += "<span class='wi-tag' data-tip='Part of what it owns is bought with borrowed money, which makes gains and losses bigger'>borrows " + r.borrow + "%</span>";
    if (num(r.mult) && r.mult !== 1) h += "<span class='wi-tag' data-tip='Resets every day, so over weeks it drifts away from the simple multiple'>" + r.mult + "x a day</span>";
    return h;
  }
  function verdict(rec, id) {
    var r = (rec.rules || []).filter(function (o) { return o.id === id; })[0], sp = (rec.ref || []).filter(function (o) { return o.id === "sp500"; })[0];
    if (!r || !r.late || !sp || !sp.late) return "";
    var a = r.late, b = sp.late, sure = Math.abs(a.t_sp || 0) >= 2;
    return "Buying these five every month since 2011 made " + p1(a.cagr) + " a year against " + p1(b.cagr) + " for the S&P 500, with a deepest fall of " + p1(-a.worst, 0) + " against " + p1(-b.worst, 0) + "." +
      (a.cagr > b.cagr ? sure ? " That gap is too steady to be luck." : " That gap could be luck." : " So the S&P 500 was the better deal.");
  }
  function scanSay(scan) {
    var c = scan.record.chosen, ref = scan.record.ref.filter(function (o) { return o.id === "sp500"; })[0];
    if (!c || !ref || !ref.late) return "";
    var any = scan.record.rules.filter(function (o) { return o.late && o.late.cagr > ref.late.cagr && (o.late.t_sp || 0) >= 2; });
    var up = scan.rows.filter(function (r) { return r.up; }).length;
    return "<b>" + (any.length ? any.length + " of " + scan.record.rules.length + " ways of picking markets beat simply holding the S&P 500 after 2011." : "No way of picking markets tested here beat simply holding the S&P 500 after 2011.") + "</b> " +
      "So read these lists as where things stand, not as a promise. Today " + up + " of " + scan.rows.length + " markets are above their 10-month average." +
      (scan.finder && scan.finder.assets ? " The <a href='/opportunity-finder.html'>opportunity finder</a>, which tests twelve kinds of setup on " + scan.finder.assets + " assets, has " + (scan.finder.passed.length ? scan.finder.passed.length + " that still pass." : "none that still pass its test.") : "");
  }

  var api = { search: search, index: index, histSvg: histSvg, histPts: histPts, mapSvg: mapSvg, money: money, verdict: verdict, scanSay: scanSay, kindOf: kindOf, norm: norm, flags: flags, version: "1.0.0" };

  api.mount = function (w) {
    var d = w.document, $ = function (id) { return d.getElementById(id); }, S = { kind: "all", hist: "level", heat: "m12", sort: null, ix: null, doc: null, cur: null, one: null, sug: [], on: -1, n: 0 };
    function get(u) { return w.fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error(u + " " + r.status); return r.json(); }); }
    function chart(t) { return "/chart.html?s=" + encodeURIComponent(t); }
    function tip(ev) {
      var t = ev.target.closest && ev.target.closest("[data-tip]"), el = $("wi-tip");
      if (!t) { el.hidden = true; return; }
      el.textContent = t.getAttribute("data-tip"); el.hidden = false;
      el.style.left = Math.min(w.innerWidth - el.offsetWidth - 8, ev.clientX + 12) + "px"; el.style.top = Math.min(w.innerHeight - el.offsetHeight - 8, ev.clientY + 14) + "px";
    }
    d.addEventListener("mousemove", tip);

    /* ---------- search box */
    function drop(list) {
      S.sug = list; S.on = -1;
      var el = $("wi-drop");
      el.innerHTML = list.map(function (o, i) { return "<div class='wi-opt' role='option' data-i='" + i + "'><div><b>" + esc(o.name) + "</b></div><span>" + esc(o.tag) + "</span></div>"; }).join("");
      el.hidden = !list.length;
    }
    function choose(o, typed) { drop([]); $("wi-q").value = typed || (o.kind === "stock" || o.kind === "fund" ? o.id : o.name); open(o, typed || $("wi-q").value); }
    function go(text) {
      var r = search(S.ix, text, 12);
      drop([]);
      if (!r.length) { nothing(text); return; }
      open(r[0], text, r.slice(1));
    }
    $("wi-q").addEventListener("input", function () { if (S.ix) drop(search(S.ix, this.value, 9)); });
    $("wi-q").addEventListener("focus", function () { this.select(); });
    $("wi-q").addEventListener("keydown", function (e) {
      if (e.key === "ArrowDown" || e.key === "ArrowUp") { e.preventDefault(); if (!S.sug.length) return; S.on = (S.on + (e.key === "ArrowDown" ? 1 : S.sug.length - 1) + (S.on < 0 && e.key === "ArrowUp" ? 1 : 0)) % S.sug.length; [].forEach.call(d.querySelectorAll(".wi-opt"), function (x, i) { x.classList.toggle("on", i === S.on); }); }
      else if (e.key === "Escape") drop([]);
    });
    $("wi-form").addEventListener("submit", function (e) { e.preventDefault(); if (!S.ix) return; if (S.on >= 0) choose(S.sug[S.on]); else go($("wi-q").value); $("wi-q").blur(); });
    $("wi-drop").addEventListener("mousedown", function (e) { var o = e.target.closest(".wi-opt"); if (o) { e.preventDefault(); choose(S.sug[+o.getAttribute("data-i")]); $("wi-q").blur(); } });
    d.addEventListener("click", function (e) { if (!e.target.closest("#wi-form")) drop([]); });

    function remember(text) {
      try { w.localStorage.setItem("jh-ways-in-last", text); } catch (e) { /* private mode */ }
      S.mine = true;
      try { w.history.replaceState(null, "", "#q=" + encodeURIComponent(text)); } catch (e) { /* file */ }
    }
    function open(o, text, others) {
      var n = ++S.n;
      remember(text || o.name);
      others = (others || search(S.ix, text || o.name, 14)).filter(function (x) { return !(x.kind === o.kind && x.id === o.id) && x.score >= 88; }).slice(0, 7);
      S.kind = "all"; S.sort = null; S.hist = "level";
      if (o.kind === "stock") return stock(o, others, n);
      if (o.kind === "private") return priv(o, others);
      if (o.kind === "fund") {
        var f = S.ix.fundOf[o.id], id = (f["in"] || [])[0];
        if (!id) return lone(f, others);
        (f["in"] || []).slice(1).forEach(function (x) { others.push({ kind: "thing", id: x, name: S.ix.thingOf[x].n, tag: "" }); });
        return thing(id, others, n, f);
      }
      return thing(o.id, others, n, null);
    }
    function also(list, lead) {
      S.others = list;
      $("wi-also").innerHTML = list.length ? "<i>" + (lead || "It can also mean:") + "</i>" + list.map(function (o, i) { return "<button class='wi-chip' data-also='" + i + "'>" + esc(o.name) + (o.tag ? " · " + esc(o.tag) : "") + "</button>"; }).join("") : "";
    }
    $("wi-also").addEventListener("click", function (e) { var b = e.target.closest("[data-also]"); if (b) choose(S.others[+b.getAttribute("data-also")]); });

    /* ---------- a market */
    function thing(id, others, n, me) {
      get("/data/ways-in/t/" + id + ".json").then(function (doc) { if (n === S.n) draw(doc, others, me); }).catch(function (e) { if (n === S.n) $("wi-status").textContent = "Could not read this one: " + e.message; });
    }
    function draw(doc, others, me) {
      var rows = objs(doc.cols, doc.rows), best = doc.best && rows.filter(function (r) { return r.t === doc.best.t; })[0], st = doc.today || {};
      S.cur = { doc: doc, rows: rows, best: best, me: me };
      $("wi-head").innerHTML = "<h2>" + esc(doc.name) + "</h2><p>" + (me ? "<b>" + esc(me.t) + "</b> (" + esc(me.n) + ") is one way into this. " + compare(me, best, rows) + " " : "") + standing(doc) + "</p>";
      also(others, me ? "Also:" : null);
      $("wi-best").innerHTML = best ? bestCard(doc, best) : none(doc, rows);
      $("wi-alts").innerHTML = ((doc.best ? doc.best.alts : doc.alts) || []).map(altCard).join("");
      hist(); table(); extra(doc);
      d.body.setAttribute("data-wi-ready", doc.id);
    }
    function standing(doc) {
      var s = doc.today, c = doc.credit, t = "";
      if (c && c.ytw && num(c.ytw.lvl)) t += "Bonds like these (" + c.name + ") yield " + p1(c.ytw.lvl) + " a year if every company pays in full" + (c.oas && num(c.oas.lvl) ? ", " + (c.oas.lvl / 100).toFixed(1) + " points more than Treasuries" : "") + (c.rec && num(c.rec.pct_all) ? ". That extra pay is wider than " + Math.round(c.rec.pct_all) + "% of the time since " + String(c.rec.start || "1996").slice(0, 4) : "") + ". ";
      if (s) t += "Over the last 12 months it " + (s.m12 >= 0 ? "gained " : "lost ") + p1(Math.abs(s.m12)) + ", and it is " + (s.avg10 >= 0 ? "above" : "below") + " its 10-month average" + (s.drop < -3 ? ", " + p1(-s.drop, 0) + " under its high" : "") + ".";
      return esc(t);
    }
    function compare(me, best, rows) {
      if (!best) return "";
      if (me.t === best.t) return "It is also the best one.";
      var r = rows.filter(function (x) { return x.t === me.t; })[0];
      if (!r || r.mult !== 1 || !num(r.share)) return "";
      if (r.share < 0.6 * best.share) return "Only " + p1(r.share, 0) + " of it is this; " + esc(best.t) + " is " + p1(best.share, 0) + ".";
      return num(r.fee) && r.fee - best.fee >= 0.02 ? esc(best.t) + " does the same job for $" + ((r.fee - best.fee) * 10).toFixed(2) + " a year less on every $1,000." : "";
    }
    function bestCard(doc, b) {
      var a = doc.best;
      return "<div class='wi-card wi-best' data-best='" + esc(b.t) + "'><div class='k'>Best way in</div><div class='t'><b>" + esc(b.t) + "</b><span>" + esc(b.n) + "</span></div><div class='wi-nums'>" +
        [[p1(b.share, 0), "is really this"], [p1(b.fee, 2), "yearly cost"], [p1(b.yld), "paid out last year"], [money(b.aum), "in the fund"]].map(function (x) { return "<div><b>" + x[0] + "</b><span>" + x[1] + "</span></div>"; }).join("") + "</div>" +
        "<ul class='wi-l wi-why'>" + a.why.map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("") + "</ul><ul class='wi-l wi-risk'>" + a.risk.map(function (x) { return "<li>" + esc(x) + "</li>"; }).join("") + "</ul>" +
        "<a class='wi-go' href='" + chart(b.t) + "'>Open the chart</a><a class='wi-go g' href='/sell.html'>When to sell</a></div>";
    }
    function none(doc, rows) {
      var r = rows.filter(function (x) { return num(x.share); })[0];
      return "<div class='wi-card'><div class='wi-best' style='border:0;background:none;padding:0'><div class='k' style='color:var(--amber)'>No fund is mostly this</div></div><p class='wi-note' style='font-size:14px;color:var(--tx)'>" +
        (r && r.share >= 60 ? "No fund spreads across all of it. The closest ones each hold one part, like " + rows.filter(function (x) { return x.share >= 60 && x.t; }).slice(0, 3).map(function (x) { return esc(x.t); }).join(", ") + ". " : r ? "The closest is " + esc(r.t || r.n) + ", and only " + p1(r.share, 0) + " of it is " + esc(doc.name.toLowerCase()) + ". " : "") + (doc.stocks ? "Owning a few of the companies below is the more direct way in." : "") + "</p></div>";
    }
    var ALT = { income: "For more income", liquid: "To trade in and out", discount: "At a discount", geared: "To move faster", falls: "If you think it falls" };
    function altCard(a) { return "<div class='wi-alt' data-t='" + esc(a[1]) + "'><i>" + ALT[a[0]] + "</i><b>" + esc(a[1]) + "</b>" + esc(a[2]) + "</div>"; }

    function hist() {
      var doc = S.cur.doc, h = doc.hist || [], c = doc.credit, m = [["level", "Growth of $100"], ["yoy", "Change on a year"]];
      if (c && c.spread_hist) m.push(["spread", "Extra yield over Treasuries"]);
      if (c && c.ytw_hist && c.ytw_hist.length > 12) m.push(["yield", "Yield"]);
      if (h.length < 14) { $("wi-hist").innerHTML = "<h3 style='margin-top:0'>History</h3><p class='wi-note'>Too new to have a record worth drawing.</p>"; return; }
      var from = (doc.hist_from || []).map(function (x) { return x[0].replace(/^[A-Z]{2,5}US[DX]$/, "the market price").replace(/^\^/, "") + " from " + mon(x[1] + "-01"); }).join(", then "), s = doc.today || {};
      $("wi-hist").innerHTML = "<div class='wi-chips' style='margin-top:0'>" + m.map(function (x) { return "<button class='wi-chip" + (S.hist === x[0] ? " on" : "") + "' data-hist='" + x[0] + "'>" + x[1] + "</button>"; }).join("") + "</div>" + histSvg(h, S.hist, c, w.innerWidth < 700) +
        "<p class='wi-note'>" + (num(s.cagr) ? p1(s.cagr) + " a year since " + mon(s.since + "-01") + ", deepest fall " + p1(-s.worst, 0) + (s.worst0 ? " (" + mon(s.worst0 + "-01") + " to " + mon(s.worst1 + "-01") + ")" : "") + ". " : "") + esc(from) + (/World Bank/.test(from) ? "" : ". Payouts put back in.") + "</p>";
    }
    function hover(ev) {
      var svg = ev.target.closest && ev.target.closest("svg[data-wi-hist]"), el = $("wi-tip");
      if (!svg || !S.cur) return;
      var q = ev.touches ? ev.touches[0] : ev, b = svg.getBoundingClientRect(), pts = histPts(S.cur.doc.hist, S.hist, S.cur.doc.credit), W = +svg.getAttribute("data-w"), x = (q.clientX - b.left) / b.width * W, i = Math.max(0, Math.min(pts.length - 1, Math.round((x - 46) / (W - 56) * (pts.length - 1)))), l = svg.querySelector(".wi-x"), xx = 46 + i / (pts.length - 1) * (W - 56);
      l.setAttribute("x1", xx); l.setAttribute("x2", xx); l.setAttribute("visibility", "visible");
      el.textContent = mon(pts[i][0]) + ": " + (S.hist === "level" ? "$" + Math.round(pts[i][1]).toLocaleString("en-US") : (S.hist === "yoy" && pts[i][1] > 0 ? "+" : "") + pts[i][1].toFixed(1) + (S.hist === "spread" ? " points" : "%")); el.hidden = false;
      el.style.left = Math.min(w.innerWidth - el.offsetWidth - 8, q.clientX + 12) + "px"; el.style.top = Math.max(4, q.clientY - 38) + "px";
    }
    $("wi-hist").addEventListener("mousemove", function (e) { if (e.target.closest("svg[data-wi-hist]")) { hover(e); e.stopPropagation(); } });
    $("wi-hist").addEventListener("touchmove", hover, { passive: true }); $("wi-hist").addEventListener("touchstart", hover, { passive: true });
    $("wi-hist").addEventListener("mouseleave", function () { var l = this.querySelector(".wi-x"); if (l) l.setAttribute("visibility", "hidden"); $("wi-tip").hidden = true; });
    $("wi-hist").addEventListener("click", function (e) { var b = e.target.closest("[data-hist]"); if (b) { S.hist = b.getAttribute("data-hist"); hist(); } });

    /* ---------- the table */
    var COL = [["t", "Fund", "l"], ["k", "Kind", "l"], ["share", "Really this", ""], ["corr", "Moves with it", ""], ["fee", "Yearly cost", ""], ["yld", "Paid out", ""], ["r1", "1 year", ""], ["r3", "3 years, yearly", ""], ["dd", "Deepest fall", ""], ["disc", "Price against value", ""], ["aum", "Size", ""], ["dv", "Traded a day", ""], ["flags", "Good to know", "l"]];
    function shown() { return S.cur.rows.filter(function (r) { return S.kind === "all" ? true : S.kind === kindOf(r); }); }
    function table() {
      var c = S.cur, rows = shown(), ks = {}, cef = false;
      c.rows.forEach(function (r) { var k = kindOf(r); ks[k] = (ks[k] || 0) + 1; });
      rows.forEach(function (r) { if (num(r.disc)) cef = true; });
      $("wi-ways-n").textContent = c.rows.length + " funds" + (c.doc.stocks ? ", and the companies themselves below" : "");
      $("wi-kinds").innerHTML = [["all", "All " + c.rows.length]].concat(Object.keys(KIND).filter(function (k) { return ks[k]; }).map(function (k) { return [k, KIND[k][0] + (KIND[k][0].slice(-4) === "fund" || k === "ETF" ? "s" : "") + " " + ks[k]]; })).map(function (x) { return "<button class='wi-chip" + (S.kind === x[0] ? " on" : "") + "' data-kind='" + x[0] + "'>" + x[1] + "</button>"; }).join("");
      var svg = mapSvg(rows, c.best && c.best.t, c.me && c.me.t, c.doc.name.replace(/ \(.*/, ""), w.innerWidth < 700);
      $("wi-map").style.display = svg ? "" : "none";
      $("wi-map").innerHTML = svg + "<div class='wi-key'>" + Object.keys(KIND).filter(function (k) { return ks[k] && k !== "UP" && k !== "DOWN"; }).map(function (k) { return "<span><i style='background:" + KIND[k][1] + "'></i>" + KIND[k][0] + "</span>"; }).join("") + "<span>Up and to the left is better. A bigger dot is a bigger fund.</span></div>";
      if (S.sort) { var k = S.sort[0], dir = S.sort[1]; rows = rows.slice().sort(function (a, b) { var x = a[k], y = b[k]; if (x == null) return 1; if (y == null) return -1; return typeof x === "string" ? dir * x.localeCompare(y) : dir * (y - x); }); }
      var cols = COL.filter(function (x) { return x[0] !== "disc" || cef; });
      $("wi-table").innerHTML = "<table class='wi-t'><thead><tr>" + cols.map(function (x) { return "<th class='" + x[2] + "' data-k='" + x[0] + "'" + (S.sort && S.sort[0] === x[0] ? " data-dir='" + (S.sort[1] < 0 ? 1 : 0) + "'" : "") + ">" + x[1] + "</th>"; }).join("") + "</tr></thead><tbody>" + rows.map(function (r) {
        var cl = c.best && r.t === c.best.t ? "best" : c.me && r.t === c.me.t ? "me" : "", src = r.src ? "Counted from " + SRC[r.src[0]] + (r.src[1] ? ", " + day(r.src[1]) + " " + r.src[1].slice(0, 4) : "") : "", cell = {
          t: "<th>" + (r.t ? "<a href='" + chart(r.t) + "'><b>" + esc(r.t) + "</b></a>" : "") + "<span>" + esc(r.n) + "</span></th>", k: "<td class='l'><span style='color:" + KIND[kindOf(r)][1] + "'>" + KIND[kindOf(r)][0] + "</span></td>",
          share: "<td data-tip='" + esc(src) + "'>" + (num(r.share) ? p1(r.share, r.share < 10 ? 1 : 0) + "<span class='wi-bar'><i style='width:" + Math.min(100, r.share) + "%'></i></span>" : "<span class='mut'>by swaps</span>") + "</td>",
          corr: "<td data-tip='1.00 = every week in step with " + esc(c.doc.bm) + ", 0 = no link'>" + (num(r.corr) ? r.corr.toFixed(2) : "–") + "</td>", fee: "<td>" + p1(r.fee, 2) + "</td>", yld: "<td>" + p1(r.yld) + "</td>",
          r1: "<td" + (r.to ? " data-tip='To " + mon(r.to + "-01") + ", payouts put back in'" : "") + ">" + chg(r.r1) + "</td>", r3: "<td>" + chg(r.r3) + "</td>", dd: "<td>" + chg(r.dd, 0) + "</td>",
          disc: "<td" + (num(r.disc_avg) ? " data-tip='Its average over the last year: " + p1(r.disc_avg) + "'" : "") + ">" + (num(r.disc) ? chg(r.disc) : "<span class='mut'>" + (r.k === "CEF" ? "not known" : "–") + "</span>") + "</td>",
          aum: "<td>" + money(r.aum) + "</td>", dv: "<td>" + money(r.dv) + "</td>", flags: "<td class='l'>" + flags(r) + "</td>" };
        return "<tr class='" + cl + "' data-r='" + esc(r.t || r.n) + "'>" + cols.map(function (x) { return cell[x[0]]; }).join("") + "</tr>";
      }).join("") + "</tbody></table>";
      $("wi-table-note").textContent = "Really this = the part of the fund's money that sits in it, counted from its own holdings. Tap a figure, or hold the pointer on it, to see where it was counted and when." + (cef ? " Closed-end funds trade away from what they hold: below zero you buy a dollar of holdings for less than a dollar, which can stay that way for years." : "") + (ks.INT ? " Interval funds aren't on an exchange; most only let you out four times a year." : "");
    }
    $("wi-kinds").addEventListener("click", function (e) { var b = e.target.closest("[data-kind]"); if (b) { S.kind = b.getAttribute("data-kind"); table(); } });
    $("wi-table").addEventListener("click", function (e) { var h = e.target.closest("th[data-k]"); if (h && S.cur && S.cur.doc) { var k = h.getAttribute("data-k"); S.sort = S.sort && S.sort[0] === k ? [k, -S.sort[1]] : [k, 1]; table(); } });

    function small(cols, rows, attr) { return "<div class='wi-scroll' data-jh-own-order style='max-height:460px' " + (attr || "") + "><table class='wi-t'><thead><tr>" + cols.map(function (c) { return "<th class='" + (c[1] || "") + "'>" + c[0] + "</th>"; }).join("") + "</tr></thead><tbody>" + rows.join("") + "</tbody></table></div>"; }
    function tick(t, n) { return "<th><a href='" + chart(t) + "'><b>" + esc(t) + "</b></a><span>" + esc(n) + "</span></th>"; }
    function extra(doc) {
      var h = "";
      if (doc.stocks && doc.stocks.rows.length) h += "<h2>The companies themselves <span>on a US exchange, biggest first</span></h2>" + small([["Company", "l"], ["Market value"], ["Price"], ["Dividend"], ["Swings against the market"], ["In the S&P 500"]],
        doc.stocks.rows.map(function (r) { return "<tr>" + tick(r[0], r[1]) + "<td>" + money(r[2]) + "</td><td>$" + (r[3] >= 1 ? r[3].toFixed(2) : r[3]) + "</td><td>" + p1(r[4]) + "</td><td>" + (num(r[5]) ? r[5].toFixed(2) + "x" : "–") + "</td><td>" + (r[6] ? "yes" : "") + "</td></tr>"; }), "id='wi-stocks'") +
        "<p class='wi-note'>One company can go to zero; a fund of them is far less likely to. <a href='/buy-check.html'>Buy checklist</a> tests each one against your own rules.</p>";
      if (doc.bonds && doc.bonds.rows.length) h += "<h2>The bonds themselves <span>the biggest ones inside " + esc(doc.bonds.from) + "</span></h2>" + small([["Company", "l"], ["Interest"], ["Due"], ["Price, cents on the dollar"], ["Part of the fund"]],
        doc.bonds.rows.map(function (r) { return "<tr><th><span style='color:var(--tx);font-size:13px'>" + esc(r[0]) + "</span></th><td>" + r[1] + "%</td><td>" + r[2] + "</td><td>" + r[3].toFixed(1) + "</td><td>" + r[4].toFixed(2) + "%</td></tr>"; }), "id='wi-bonds'") +
        "<p class='wi-note'>Most of these were sold only to big investors (the 144A rule), so a small account usually can't buy them one by one. The fund is the practical way in.</p>";
      if (doc.issuers && doc.issuers.length) h += "<h2>Stocks of companies with these bonds <span>listed companies whose own debt is in the fund</span></h2>" + small([["Company", "l"], ["Market value"], ["Price"], ["Swings against the market"]],
        doc.issuers.map(function (r) { return "<tr>" + tick(r[0], r[1]) + "<td>" + money(r[2]) + "</td><td>$" + (r[3] || 0).toFixed(2) + "</td><td>" + (num(r[4]) ? r[4].toFixed(2) + "x" : "–") + "</td></tr>"; }), "id='wi-issuers'") +
        "<p class='wi-note'>The riskiest way in. If the company can't pay, bondholders are paid first and the shares are usually worth nothing.</p>";
      $("wi-extra").innerHTML = h;
    }

    /* ---------- one company */
    function stock(o, others, n) {
      var s = S.ix.stockOf[o.id];
      Promise.all([S.one ? Promise.resolve(S.one) : get("/data/ways-in/one.json"), get("/data/etf-holdings/s/" + encodeURIComponent(o.id) + ".json").catch(function () { return null; })]).then(function (r) {
        if (n !== S.n) return;
        S.one = r[0];
        var one = r[0].funds[o.id] || [], th = r[0].themes[o.id] || [], held = r[1] ? objs(r[1].columns, r[1].rows) : [];
        held = held.map(function (h) { var f = S.ix.fundOf[h.fund] || {}; return { t: h.fund, n: h.name, w: h.weight_pct, fee: f.fee, aum: f.aum, dv: f.dv, mult: f.mult == null ? 1 : f.mult, cls: f }; }).filter(function (h) { return num(h.w) && h.w > 0 && h.w <= 100 && h.mult === 1 && !one.some(function (x) { return x[0] === h.t; }); }).sort(function (a, b) { return b.w - a.w; });
        S.cur = null;
        th.forEach(function (id) { if (S.ix.thingOf[id] && !others.some(function (x) { return x.id === id; })) others.push({ kind: "thing", id: id, name: S.ix.thingOf[id].n, tag: "" }); });
        $("wi-head").innerHTML = "<h2>" + esc(s.n) + " (" + esc(s.t) + ")</h2><p>" + esc(s.ind) + ", worth " + money(s.cap) + "." + (r[1] ? " " + (r[1].funds || held.length) + " US funds hold it." : "") + "</p>";
        also(others, "Wider ways in, and other meanings:");
        var top = held.filter(function (h) { return (h.aum || 0) > 5e7 && (h.dv || 0) > 5e5; })[0] || held[0], up = one.filter(function (x) { return x[2] > 1 && !x[3]; })[0], dn = one.filter(function (x) { return x[2] < 0 && !x[3]; })[0], inc = one.filter(function (x) { return x[3] && x[2] === 1; })[0];
        $("wi-best").innerHTML = "<div class='wi-card wi-best' data-best='" + esc(s.t) + "'><div class='k'>Best way in</div><div class='t'><b>" + esc(s.t) + "</b><span>the share itself</span></div><ul class='wi-l wi-why'><li>All of your money is in the company, with no yearly cost.</li><li>You get its dividends and its votes.</li></ul><ul class='wi-l wi-risk'><li>One company can fall hard and never come back. " +
          (top ? esc(top.t) + " is the calmer way: " + p1(top.w) + " of it is " + esc(s.t) + ", the rest is spread over other companies." : "") + "</li></ul><a class='wi-go' href='" + chart(s.t) + "'>Open the chart</a><a class='wi-go g' href='/buy-check.html?s=" + encodeURIComponent(s.t) + "'>Buy checklist</a></div>";
        var cards = [];
        if (inc) cards.push(["income", inc[0], "Sells options on it for income (" + inc[1] + ")."]);
        if (up) cards.push(["geared", up[0], "Moves about " + up[2] + " times as much each day. For days, not months."]);
        if (dn) cards.push(["falls", dn[0], "Gains when it falls (" + dn[2] + "x each day)."]);
        $("wi-alts").innerHTML = cards.map(altCard).join("");
        $("wi-hist").innerHTML = "<h3 style='margin-top:0'>Funds with the most of it</h3>" + bars(held.slice(0, 14));
        $("wi-ways-n").textContent = held.length + one.length + " funds"; $("wi-kinds").innerHTML = ""; $("wi-map").style.display = "none";
        $("wi-table").innerHTML = small([["Fund", "l"], ["Part that is " + esc(s.t)], ["Yearly cost"], ["Size"], ["Traded a day"], ["Good to know", "l"]],
          one.map(function (x) { return "<tr>" + tick(x[0], x[1]) + "<td class='mut'>built on it</td><td>" + p1(x[5], 2) + "</td><td>" + money(x[4]) + "</td><td>" + money(x[6]) + "</td><td class='l'>" + flags({ mult: x[2], flags: x[3] ? "o" : "" }) + "</td></tr>"; })
            .concat(held.slice(0, 80).map(function (h) { return "<tr>" + tick(h.t, h.n) + "<td>" + p1(h.w, h.w < 1 ? 2 : 1) + "<span class='wi-bar'><i style='width:" + Math.min(100, h.w * 4) + "%'></i></span></td><td>" + p1(h.fee, 2) + "</td><td>" + money(h.aum) + "</td><td>" + money(h.dv) + "</td><td class='l'></td></tr>"; }))).replace(/^<div[^>]*>/, "").replace(/<\/div>$/, "");
        $("wi-table-note").textContent = "Funds built on this one company come first, then funds by how much of it they hold. Bar: full at 25%."; $("wi-extra").innerHTML = "";
        d.body.setAttribute("data-wi-ready", "stock:" + s.t);
      }).catch(function (e) { $("wi-status").textContent = "Could not read this one: " + e.message; });
    }
    function bars(list) {
      if (!list.length) return "<p class='wi-note'>No US fund lists it.</p>";
      var W = 640, rh = 22, top = Math.max.apply(null, list.map(function (r) { return r.w; })), s = "";
      list.forEach(function (r, i) { var y = i * rh + 4, bw = Math.max(2, r.w / top * (W - 190)); s += "<text class='lb' x='0' y='" + (y + 13) + "'>" + esc(r.t || r.n.slice(0, 18)) + "</text><rect x='70' y='" + (y + 2) + "' width='" + bw.toFixed(1) + "' height='14' rx='3' fill='#22d3a5' data-tip='" + esc(r.n) + "'/><text x='" + (76 + bw).toFixed(1) + "' y='" + (y + 13) + "'>" + p1(r.w) + "</text>"; });
      return "<svg class='wi-svg' viewBox='0 0 " + W + " " + (list.length * rh + 8) + "' data-wi-bars='" + list.length + "'>" + s + "</svg>";
    }

    /* ---------- a private company */
    function priv(o, others) {
      var p = S.ix.priv.filter(function (x) { return x.n === o.id; })[0], f = p.f.map(function (r) { return { t: r[0], n: r[1], k: r[2], w: r[3], disc: r[4] }; }), b = f.filter(function (x) { return x.k !== "MF"; })[0] || f[0];
      S.cur = null;
      $("wi-head").innerHTML = "<h2>" + esc(p.n) + "</h2><p>A private company: there is no share to buy. " + p.k + " US funds owned some of it in their newest SEC filings, " + money(p.v) + " together.</p>";
      also(others);
      $("wi-best").innerHTML = "<div class='wi-card wi-best' data-best='" + esc(b.t) + "'><div class='k'>Most of it you can buy</div><div class='t'><b>" + esc(b.t) + "</b><span>" + esc(b.n) + "</span></div><ul class='wi-l wi-why'><li>" + p1(b.w) + " of it was " + esc(p.n) + " at its last filing.</li></ul><ul class='wi-l wi-risk'><li>The other " + p1(100 - b.w, 0) + " is something else, so check what else you are buying.</li><li>Nobody trades this company every day, so the fund sets its price itself.</li>" + (num(b.disc) ? "<li>" + esc(b.t) + (b.disc > 0 ? " sells for " + p1(b.disc, 0) + " more than what it says its holdings are worth." : " sells for " + p1(-b.disc, 0) + " less than what it says its holdings are worth.") + "</li>" : "") + "</ul><a class='wi-go' href='" + chart(b.t) + "'>Open the chart</a></div>";
      $("wi-alts").innerHTML = ""; $("wi-hist").innerHTML = "<h3 style='margin-top:0'>Part of each fund that is " + esc(p.n) + "</h3>" + bars(f);
      $("wi-ways-n").textContent = f.length + " funds with the most"; $("wi-kinds").innerHTML = ""; $("wi-map").style.display = "none";
      $("wi-table").innerHTML = "<table class='wi-t'><thead><tr><th class='l'>Fund</th><th class='l'>Kind</th><th>Part that is it</th><th>Yearly cost</th><th>Size</th></tr></thead><tbody>" + f.map(function (r) { var q = S.ix.fundOf[r.t] || {}; return "<tr>" + tick(r.t, r.n) + "<td class='l'>" + KIND[r.k][0] + "</td><td>" + p1(r.w, 2) + "</td><td>" + p1(q.fee, 2) + "</td><td>" + money(q.aum) + "</td></tr>"; }).join("") + "</tbody></table>";
      $("wi-table-note").textContent = "From each fund's newest quarterly SEC filing; what it holds today can differ."; $("wi-extra").innerHTML = "";
      d.body.setAttribute("data-wi-ready", "private:" + p.n);
    }
    function lone(f, others) {
      S.cur = null;
      $("wi-head").innerHTML = "<h2>" + esc(f.n) + " (" + esc(f.t) + ")</h2><p>This fund isn't mostly one market that this page follows, so there is nothing to rank it against. <a href='/etf-holdings.html#" + encodeURIComponent(f.t) + "'>See what it holds</a>.</p>";
      also(others);
      $("wi-best").innerHTML = "<div class='wi-card'><div class='wi-nums'>" + [[p1(f.fee, 2), "yearly cost"], [p1(f.yld), "paid out last year"], [money(f.aum), "in the fund"], [money(f.dv), "traded a day"]].map(function (x) { return "<div><b>" + x[0] + "</b><span>" + x[1] + "</span></div>"; }).join("") + "</div><a class='wi-go' href='" + chart(f.t) + "'>Open the chart</a></div>";
      ["wi-alts", "wi-hist", "wi-kinds", "wi-table", "wi-extra", "wi-ways-n", "wi-table-note"].forEach(function (i) { $(i).innerHTML = ""; }); $("wi-map").style.display = "none";
      d.body.setAttribute("data-wi-ready", "fund:" + f.t);
    }
    function nothing(text) {
      S.cur = null; S.n++;
      $("wi-head").innerHTML = "<h2>Nothing found for “" + esc(text) + "”</h2><p>Try the plain name of the market or company, or a US ticker. Shares listed only outside the US aren't covered.</p>";
      ["wi-also", "wi-best", "wi-alts", "wi-hist", "wi-kinds", "wi-table", "wi-extra", "wi-ways-n", "wi-table-note"].forEach(function (i) { $(i).innerHTML = ""; }); $("wi-map").style.display = "none";
      d.body.setAttribute("data-wi-ready", "none");
    }

    /* ---------- the scan */
    function scan() {
      var s = S.doc.scan, by = {};
      s.rows.forEach(function (r) { by[r.id] = r; });
      S.by = by;
      $("wi-scan-d").textContent = s.rows.length + " markets, prices to " + mon(s.as_of + "-01");
      $("wi-scan-say").innerHTML = scanSay(s);
      $("wi-lists").innerHTML = s.lists.map(function (l) {
        return "<div class='wi-card' data-list='" + l.id + "'><h3>" + esc(l.name) + "</h3><p>" + esc(l.how) + "</p>" + (l.ids.length ? l.ids.map(function (i) { var r = by[i]; return "<div class='wi-it' data-id='" + i + "'><b>" + esc(r.n) + "</b><em class='mut'>" + esc(r.b || "") + "</em><em>" + chg(l.id === "turning" ? r.y5 : r.m12) + "</em></div>"; }).join("") : "<p>Nothing fits today.</p>") + "<p class='wi-verd'>" + verdict(s.record, l.id) + "</p></div>";
      }).join("");
      heat(); board(); record();
    }
    var HEAT = [["m12", "12-month gain", 30], ["m3", "3-month gain", 12], ["avg", "Against its 10-month average", 10], ["drop", "Fall from its high", 30], ["y5", "5 years, yearly", 15]];
    function heat() {
      var h = HEAT.filter(function (x) { return x[0] === S.heat; })[0], g = {}, order = [];
      $("wi-heat-l").textContent = h[1].charAt(0).toLowerCase() + h[1].slice(1);
      $("wi-heat-m").innerHTML = HEAT.map(function (x) { return "<button class='wi-chip" + (x[0] === S.heat ? " on" : "") + "' data-h='" + x[0] + "'>" + x[1] + "</button>"; }).join("");
      S.doc.scan.rows.forEach(function (r) { if (!g[r.c]) { g[r.c] = []; order.push(r.c); } g[r.c].push(r); });
      order.sort(function (a, b) { return (b === "Stocks") - (a === "Stocks") || g[b].length - g[a].length; });
      $("wi-heat").innerHTML = order.map(function (c) {
        return "<div class='wi-group'>" + esc(c) + "</div><div class='wi-heat'>" + g[c].slice().sort(function (a, b) { return (b.id === "sp500") - (a.id === "sp500") || (b[h[0]] == null ? -999 : b[h[0]]) - (a[h[0]] == null ? -999 : a[h[0]]); }).map(function (r) { var v = r[h[0]]; return "<div class='wi-cell' data-id='" + r.id + "' style='background:" + heatColor(v, h[2]) + "'>" + esc(r.n.replace(/ \(.*/, "")) + "<b>" + (num(v) ? (v > 0 ? "+" : "") + v.toFixed(0) + "%" : "–") + "</b></div>"; }).join("") + "</div>";
      }).join("");
    }
    function board() {
      var rows = S.doc.scan.rows.slice().sort(function (a, b) { return (b.id === "sp500") - (a.id === "sp500"); });
      $("wi-board").innerHTML = "<table class='wi-t long'><thead><tr>" + ["Market", "Best way in", "12 months", "3 months", "1 month", "Against 10-month average", "Under its high", "5 years, yearly", "Cheap or dear", "Swings a year", "Yield"].map(function (x, i) { return "<th" + (i < 2 ? " class='l'" : "") + ">" + x + "</th>"; }).join("") + "</tr></thead><tbody>" + rows.map(function (r) {
        return "<tr data-id='" + r.id + "'" + (r.id === "sp500" ? " class='best'" : "") + "><th><b style='font-family:inherit'>" + esc(r.n) + "</b><span>" + esc(r.c) + "</span></th><td class='l'>" + esc(r.b || "–") + "</td><td>" + chg(r.m12) + "</td><td>" + chg(r.m3) + "</td><td>" + chg(r.m1) + "</td><td>" + chg(r.avg) + "</td><td>" + chg(r.drop, 0) + "</td><td>" + chg(r.y5) + "</td><td data-tip='Its last five years against all its earlier five-year stretches: 0 = the worst it has had, 100 = the best'>" + (num(r.y5rank) ? r.y5rank + " of 100" : "–") + "</td><td>" + p1(r.vol, 0) + "</td><td>" + (num(r.ytw) ? p1(r.ytw) : p1(r.yld)) + "</td></tr>";
      }).join("") + "</tbody></table>";
    }
    function record() {
      var r = S.doc.scan.record, c = r.chosen, all = r.ref.concat(r.rules), P = S.doc.pick_test;
      if (r.curve && r.curve.rule) $("wi-curve").innerHTML = curveSvg(r.curve, c.name);
      function tds(o) { return o ? "<td>" + p1(o.cagr) + "</td><td>" + p1(o.vol, 0) + "</td><td>" + p1(o.worst, 0) + "</td><td>" + o.sharpe.toFixed(2) + "</td>" : "<td colspan='4' class='mut'>no record</td>"; }
      $("wi-record").innerHTML = "<table class='wi-t long'><thead><tr><th class='l'>Rule, five markets a month</th><th>1997-2010 a year</th><th>Swings</th><th>Deepest fall</th><th>Gain for its swings</th><th>2011 on, a year</th><th>Swings</th><th>Deepest fall</th><th>Gain for its swings</th><th class='l'>Beat the S&P 500?</th></tr></thead><tbody>" + all.map(function (o) {
        var ref = o.id === "sp500" || o.id === "even", l = o.late, sp = r.ref[0].late, w = ref ? "" : !l ? "" : l.cagr > sp.cagr ? (l.t_sp || 0) >= 2 ? "yes" : "more, but it could be luck" : "no";
        return "<tr" + (o.id === "sp500" ? " class='best'" : "") + "><th><b style='font-family:inherit'>" + esc(o.name) + "</b>" + (c && c.rule === o.id ? "<span>the best one before 2011, drawn above</span>" : "") + "</th>" + tds(o.early) + tds(o.late) + "<td class='l'>" + w + "</td></tr>";
      }).join("") + "</tbody></table>";
      $("wi-record-note").textContent = "Each month end every rule ranks up to " + r.markets + " markets with data up to that day, buys the top five in equal parts and pays 0.15% on whatever it changes. Before a fund existed its index or an older fund stands in, and a market enters only once it had a year of prices. The markets were picked today, so ones that people have forgotten are missing and the early years look a little better than they were.";
      var m = S.doc.counts;
      $("wi-method").innerHTML = "<p class='wi-note'><b>The pick.</b> Among plain funds that are almost all the thing you typed and move with it, it takes the one that costs least to own for a year: its fee plus an estimate of what you lose buying and selling it, from how much it trades. It never picks a fund with borrowing built in, one that sells options, or one that ends on a date.</p>" +
        (P ? "<p class='wi-note'><b>Tested on the past.</b> At " + P.dates + " dates from " + mon(P.from + "-01") + " to " + mon(P.to + "-01") + ", with only what was filed by then, it made " + P.picks + " picks. A year later they had cost " + P.fee_pick + "% against " + P.fee_avg + "% for the average fund like them, and ended " + P.off_pick + " points from the middle of their group against " + P.off_avg + ". They did not earn more: " + Math.abs(P.gap) + " points " + (P.gap < 0 ? "less" : "more") + " a year, which is noise. So the pick gets you the market you asked for, cheaply. It doesn't make that market a good buy.</p>" : "") +
        "<p class='wi-note'><b>What it counts.</b> " + m.etf.toLocaleString("en-US") + " ETFs from their own daily lists, " + m.cef + " closed-end funds, " + m.mf.toLocaleString("en-US") + " mutual funds and " + m["int"] + " interval funds from their SEC filings (" + esc(m.nport_set.slice(0, 6).toUpperCase().replace("Q", " Q")) + ", so up to six months old), and " + m.stocks.toLocaleString("en-US") + " US-listed companies. Bond ratings come from iShares' own tables; for other funds each bond is matched to funds that may hold one rating only, which lands close to the funds' own count (CCC in HYG: 5.7% against 6.6% published; in BGH, a closed-end fund: 14% against 15%).</p>" +
        "<p class='wi-note'><b>What it can't see.</b> Shares listed only outside the US, single bonds you could buy, options, and what a fund did since its last filing. Closed-end fund yearly costs include interest on what they borrow. Yields are what was paid over the last year, not a promise.</p>" +
        "<p class='wi-note'>Sources: " + S.doc.source.map(function (x) { return "<a href='" + esc(x.url) + "'>" + esc(x.name) + "</a>"; }).join("; ") + ". Refreshed every day. For your own use, not advice.</p>";
    }
    function byId(e) { var b = e.target.closest("[data-id]"); if (!b) return; var t = S.ix.thingOf[b.getAttribute("data-id")]; choose({ kind: "thing", id: t.id, name: t.n }, t.n); $("s-answer").scrollIntoView({ behavior: "smooth" }); }
    ["wi-lists", "wi-heat", "wi-board"].forEach(function (i) { $(i).addEventListener("click", byId); });
    $("wi-heat-m").addEventListener("click", function (e) { var b = e.target.closest("[data-h]"); if (b) { S.heat = b.getAttribute("data-h"); heat(); } });

    /* ---------- start */
    $("wi-try").innerHTML = "<i>Try:</i>" + TRY.map(function (t) { return "<button class='wi-chip' data-try='" + t + "'>" + t + "</button>"; }).join("");
    $("wi-try").addEventListener("click", function (e) { var b = e.target.closest("[data-try]"); if (b && S.ix) { $("wi-q").value = b.getAttribute("data-try"); go(b.getAttribute("data-try")); } });
    function fromHash() { var m = /[#&?]q=([^&]+)/.exec(w.location.hash || w.location.search || ""); return m ? decodeURIComponent(m[1].replace(/\+/g, " ")) : null; }
    w.addEventListener("hashchange", function () { var q = fromHash(); if (q && S.ix && q !== $("wi-q").value) { $("wi-q").value = q; go(q); } });
    get("/data/ways-in.json").then(function (doc) {
      S.doc = doc; S.ix = index(doc);
      $("wi-status").textContent = "Read " + String(doc.generated_at).replace("T", " ").slice(0, 16) + " UTC · " + doc.counts.things + " markets, " + (doc.counts.etf + doc.counts.cef + doc.counts.mf + doc.counts["int"]).toLocaleString("en-US") + " funds, " + doc.counts.stocks.toLocaleString("en-US") + " companies";
      var last = null; try { last = w.localStorage.getItem("jh-ways-in-last"); } catch (e) { /* private mode */ }
      var q = fromHash() || last || "CCC";
      $("wi-q").value = q; scan(); go(q);
    }).catch(function (e) { $("wi-status").textContent = "The list could not be read: " + e.message; });
    api.state = S;
  };
  if (typeof module === "object" && module.exports) module.exports = api;
  root.JHWaysIn = api;
})(typeof window !== "undefined" ? window : this);
