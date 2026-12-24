/* jh-who-buys.js 1.0.0 (2026-12-24) - who is buying: company insiders since 2008, big funds since 2013, beside retail.
 *
 * Khalid, 2026-12-24 00:10 UTC: "Anymore critical data we need to get ... especially institutional data and institutional buying
 * and selling and rtf buying and selling ... etf stock buying and selling".
 * Reads data/who-buys.json, data/who-buys/history.json and data/who-buys/s/<T>.json (justhodl-who-buys). S&P 500 first. */
(function (root) {
  "use strict";
  var VERSION = "1.0.1";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function num(x) { return typeof x === "number" && isFinite(x); }
  function pc(x, nd) { if (!num(x)) return "\u2014"; var v = Math.abs(x * 100).toFixed(nd == null ? 1 : nd); return (+v === 0 ? "" : x > 0 ? "+" : "\u2212") + v + "%"; }
  function pp(x, nd) { return num(x) ? (x * 100).toFixed(nd || 0) + "%" : "\u2014"; }
  function pts(x) { if (!num(x)) return "\u2014"; var v = Math.abs(x * 100).toFixed(1); return (+v === 0 ? "" : x > 0 ? "+" : "\u2212") + v + " pts"; }
  var READ = { both: ["Both buying", "g"], insiders: ["Insiders buying", "g"], funds: ["Funds arriving", "y"], leaving: ["Both leaving", "r"], none: ["\u2014", ""] };
  var INS = { cluster: ["several buying", "g"], buying: ["buying", "g"], mixed: ["mixed", "y"], "some selling": ["some selling", ""], selling: ["selling", "r"], quiet: ["quiet", ""] };
  var FUND = { arriving: ["arriving", "g"], leaving: ["leaving", "r"], steady: ["steady", ""] };
  var RET = { CAPITULATING: ["giving up", "r"], SELLING: ["selling", "r"], SELLING_RIP: ["selling the rise", "r"], BUYING: ["buying", "g"], BUYING_DIP: ["buying the dip", "g"], CHASING: ["chasing", "y"], NEUTRAL: ["neutral", ""] };

  /* ---------------------------------------------------------------- pure helpers (tested) */
  function tag(map, k) { var x = map[k]; return x && x[0] !== "\u2014" ? "<span class='wb-tag " + x[1] + "'>" + esc(x[0]) + "</span>" : "\u2014"; }
  function filter(board, mode, q) {
    q = (q || "").toUpperCase().trim();
    return (board || []).filter(function (r) {
      if (q) return r.t.indexOf(q) === 0 || String(r.name || "").toUpperCase().indexOf(q) >= 0;
      if (mode === "held") return r.held;
      if (mode === "all") return true;
      if (mode === "insiders") return r.read === "insiders" || r.read === "both";
      if (mode === "funds") return r.fund === "arriving";
      if (mode === "out") return r.fund === "leaving";
      return r.read === mode;
    });
  }
  /* lines over time. series: [{c: colour, p: [[ym, value]...]}], fmt(value) */
  function lineSvg(series, w, h, fmt, zero) {
    var keys = [], seen = {}, all = [];
    series.forEach(function (s) { s.p.forEach(function (r) { if (!seen[r[0]]) { seen[r[0]] = 1; keys.push(r[0]); } if (num(r[1])) all.push(r[1]); }); });
    keys.sort();
    if (keys.length < 8 || all.length < 8) return "";
    var lo = Math.min.apply(null, all), hi = Math.max.apply(null, all);
    if (zero) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (hi === lo) hi = lo + 1;
    var pad = (hi - lo) * 0.04; hi += pad; if (!(lo >= 0 && lo - pad < 0)) lo -= pad;
    var L = 52, R = 10, T = 10, B = 24, n = keys.length, ix = {};
    keys.forEach(function (k, i) { ix[k] = i; });
    function X(i) { return L + i * (w - L - R) / (n - 1); }
    function Y(v) { return T + (hi - v) / (hi - lo) * (h - T - B); }
    var s = "<svg viewBox='0 0 " + w + " " + h + "' preserveAspectRatio='none'>";
    for (var g = 0; g <= 4; g++) { var v = lo + (hi - lo) * g / 4, y = Y(v); s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + y.toFixed(1) + "' y2='" + y.toFixed(1) + "' stroke='#1c1c1c'/><text x='" + (L - 6) + "' y='" + (y + 3).toFixed(1) + "' text-anchor='end'>" + esc(fmt(v)) + "</text>"; }
    if (zero) s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#555'/>";
    var yr = {};
    keys.forEach(function (k, i) { var y4 = k.slice(0, 4); if (!yr[y4]) { yr[y4] = 1; if (+y4 % (w < 560 ? 4 : 2) === 0 && X(i) > L + 14 && X(i) < w - 26) s += "<text x='" + X(i).toFixed(1) + "' y='" + (h - 7) + "' text-anchor='middle'>" + y4 + "</text>"; } });
    series.forEach(function (q) {
      var seg = [];
      q.p.forEach(function (r) { if (num(r[1])) seg.push(X(ix[r[0]]).toFixed(1) + "," + Y(r[1]).toFixed(1)); });
      s += "<polyline class='now' fill='none' stroke='" + q.c + "' stroke-width='" + (q.w || 1.6) + "' points='" + seg.join(" ") + "'/>";
    });
    return s + "</svg>";
  }
  /* insiders per month: buyers up, sellers down */
  function barSvg(rows, w, h) {
    if (!rows || !rows.length) return "";
    var mx = 1, a = rows[0][0], b = rows[rows.length - 1][0];
    rows.forEach(function (r) { mx = Math.max(mx, r[1], r[2]); });
    function mi(m) { return +m.slice(0, 4) * 12 + +m.slice(5, 7); }
    var n = Math.max(12, mi(b) - mi(a) + 1), L = 52, R = 10, T = 8, B = 22, mid = T + (h - T - B) / 2, bw = Math.max(1.2, (w - L - R) / n * 0.75), half = (h - T - B) / 2;
    function X(m) { return L + (mi(m) - mi(a)) * (w - L - R) / n; }
    var s = "<svg viewBox='0 0 " + w + " " + h + "' preserveAspectRatio='none' class='bars'><line x1='" + L + "' x2='" + (w - R) + "' y1='" + mid + "' y2='" + mid + "' stroke='#555'/><text x='" + (L - 6) + "' y='" + (T + 9) + "' text-anchor='end'>" + mx + "</text><text x='" + (L - 6) + "' y='" + (h - B) + "' text-anchor='end'>" + mx + "</text>";
    rows.forEach(function (r) {
      var x = X(r[0]).toFixed(1);
      if (r[1]) s += "<rect x='" + x + "' y='" + (mid - half * r[1] / mx).toFixed(1) + "' width='" + bw.toFixed(1) + "' height='" + (half * r[1] / mx).toFixed(1) + "' fill='#22c55e'/>";
      if (r[2]) s += "<rect x='" + x + "' y='" + mid + "' width='" + bw.toFixed(1) + "' height='" + (half * r[2] / mx).toFixed(1) + "' fill='#ef4444'/>";
    });
    for (var y = +a.slice(0, 4) + 1; y <= +b.slice(0, 4); y++) if (y % (w < 560 ? 4 : 2) === 0) s += "<text x='" + X(y + "-01").toFixed(1) + "' y='" + (h - 6) + "' text-anchor='middle'>" + y + "</text>";
    return s + "</svg>";
  }

  /* ---------------------------------------------------------------- page */
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var D = null, H = null, O = null, mode = "both", q = "", iy = false, fk = 1, fy = false, sel = null, LIMIT = 120;
    var FN = { 1: "Companies more funds bought than sold", 6: "Funds buying the S&P 500 fund", 2: "Puts as a share of options", 4: "Puts on the S&P 500 fund", 3: "Owned by big funds (middle company)" };
    function getJSON(u) { return win.fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    /* drawn at the width it is shown, so the axis words keep their shape on a phone */
    function wide(id) { var e = $(id), c = e && e.clientWidth ? e.clientWidth - 28 : 0; return c > 200 ? Math.round(c) : 1000; }
    function bar(v) { return num(v) ? "<span class='wb-st'><i style='left:" + Math.max(0, Math.min(67, v * 67)).toFixed(0) + "px'></i></span>" : ""; }
    function nbc(v) { return !num(v) ? "" : v > 0.55 ? "pos" : v < 0.45 ? "neg" : ""; }
    function moves(r) { var m = r.mv; return m && m.length ? m[0].toLocaleString("en-US") + " / " + m[1].toLocaleString("en-US") : "\u2014"; }
    function rankWord(v) { return num(v) ? "higher than " + pp(v) + " of its past" : ""; }
    function side(v) { return !num(v) ? "" : v >= 0.8 ? "pos" : v <= 0.2 ? "neg" : "warn"; }
    function tiles() {
      var n = D.now || {}, c = D.counts || {};
      var t = [["S&P 500: insiders net buying", pp(n.ins_sp), "of companies with trades, " + rankWord(n.ins_sp_rank), side(n.ins_sp_rank)],
        ["S&P 500: big funds net buying", pp(n.breadth), "of companies had more funds buying than selling in the quarter to " + String(n.quarter || "").slice(0, 7) + ", " + rankWord(n.breadth_rank), side(n.breadth_rank)],
        ["Funds' puts on S&P 500 companies", pp(n.puts), "of the options they hold, " + rankWord(n.puts_rank), n.puts_rank >= 0.8 ? "neg" : "warn"],
        ["Several insiders buying", (n.clusters || 0) + " companies", "over $300M, two or more people in three months", "pos"]];
      $("wb-tiles").innerHTML = t.map(function (x) { return "<div class='wb-tile'><span class='lbl'>" + esc(x[0]) + "</span><span class='big " + x[3] + "'>" + esc(x[1]) + "</span><span class='say'>" + esc(x[2]) + "</span></div>"; }).join("");
      $("wb-say").innerHTML = "In the S&amp;P 500, <b>" + (c.both || 0) + "</b> companies have both insiders buying and big funds arriving, <b>" + (c.insiders || 0) + "</b> insiders only, <b>" + (c.funds || 0) + "</b> funds only, and both are leaving <b>" + (c.leaving || 0) + "</b>.";
    }
    function two(id, a, on) { return "<button type='button' data-" + id + "='0' class='" + (!on ? "on" : "") + "'>Level</button><button type='button' data-" + id + "='1' class='" + (on ? "on" : "") + "'>Change on a year</button>"; }
    function charts() {
      if (!H) return;
      var m = H.months || [], qs = H.quarters || [], n = D ? D.now || {} : {};
      $("wb-ichips").innerHTML = two("iy", 0, iy);
      $("wb-ins").innerHTML = lineSvg([{ c: "#e5e5e5", w: 1.1, p: m.map(function (r) { return [r[0], iy ? r[7] : r[2]]; }) }, { c: "#F0B429", p: m.map(function (r) { return [r[0], iy ? r[6] : r[1]]; }) }], wide("wb-ins"), 300, iy ? function (v) { return pts(v).replace(" pts", ""); } : function (v) { return pp(v); }, iy);
      var L = m[m.length - 1] || [];
      $("wb-isay").textContent = "Now " + pp(L[1]) + " in the S&P 500 (" + pts(L[6]) + " on a year) and " + pp(L[2]) + " among all companies (" + pts(L[7]) + "). Insiders sell most of the time because they are paid in shares, so read the level against its own past.";
      $("wb-fchips").innerHTML = [1, 6, 2, 4, 3].map(function (k) { return "<button type='button' data-fk='" + k + "' class='" + (k === fk ? "on" : "") + "'>" + esc(FN[k]) + "</button>"; }).join("") + "<span style='width:14px'></span>" + two("fy", 0, fy);
      var by = {}; qs.forEach(function (r) { by[r[0]] = r[fk]; });
      function ya(k) { var p = (+k.slice(0, 4) - 1) + k.slice(4); return num(by[k]) && num(by[p]) ? by[k] - by[p] : null; }
      $("wb-funds").innerHTML = lineSvg([{ c: "#F0B429", p: qs.map(function (r) { return [r[0], fy ? ya(r[0]) : r[fk]]; }) }], wide("wb-funds"), 300, fy ? function (v) { return pts(v).replace(" pts", ""); } : function (v) { return pp(v); }, fy);
      var Q = qs[qs.length - 1] || [];
      $("wb-fsay").textContent = FN[fk] + ": " + pp(Q[fk]) + " in the quarter to " + Q[0] + " (" + pts(ya(Q[0] || "0000-00")) + " on a year), from " + (Q[5] || 0).toLocaleString("en-US") + " filers. Funds report up to 45 days after a quarter ends.";
    }
    function chips() {
      $("wb-chips").innerHTML = [["both", "Both buying"], ["insiders", "Insiders buying"], ["funds", "Funds arriving"], ["out", "Funds leaving"], ["all", "All"], ["held", "Your holdings"]].map(function (c) { return "<button type='button' data-f='" + c[0] + "' class='" + (c[0] === mode && !q ? "on" : "") + "'>" + c[1] + "</button>"; }).join("") + "<input class='wb-search' id='wb-q' placeholder='Find ticker' value='" + esc(q) + "'>";
    }
    var HEAD = "<thead><tr><th>Company</th><th>Together</th><th>Insiders, three months</th><th class='num'>Buyers / sellers</th><th class='num'>Fund holders on a year</th><th class='num'>Funds buying, last quarter</th><th class='num'>Started / sold out</th><th class='num'>Owned by big funds</th><th>Retail</th></tr></thead>";
    function bench() {
      var n = D.now || {};
      return "<tr data-t='S&P 500' class='bench'><td class='nm'><b>S&amp;P 500</b><small>all members together</small></td><td data-l='Together'>\u2014</td><td data-l='Insiders'>" + pp(n.ins_sp) + " of companies net buying" + bar(n.ins_sp_rank) + "</td><td class='num' data-l='Buyers / sellers'>\u2014</td><td class='num' data-l='Fund holders'>\u2014</td><td class='num' data-l='Funds buying'>" + pp(n.breadth) + " of companies net bought</td><td class='num' data-l='Started / sold out'>\u2014</td><td class='num' data-l='Owned by big funds'>" + pp(n.own) + "</td><td data-l='Retail'>\u2014</td></tr>";
    }
    function row(r) {
      return "<tr data-t='" + esc(r.t) + "' data-r='1' class='" + (r.t === sel ? "sel " : "") + (r.held ? "held" : "") + "'><td class='nm'><b>" + esc(r.t) + "</b><small>" + esc((r.name || "") + (r.sector ? " \u00b7 " + r.sector : "") + (r.held ? " \u00b7 you hold it" : "")) + "</small></td><td data-l='Together'>" + tag(READ, r.read) + "</td><td data-l='Insiders'>" + tag(INS, r.ins) + "</td><td class='num' data-l='Buyers / sellers'>" + r.ib + " / " + r.is + "</td>" +
        "<td class='num " + (r.fy > 0 ? "pos" : r.fy < 0 ? "neg" : "") + "' data-l='Fund holders on a year'>" + pc(r.fy) + bar(r.frk) + "</td><td class='num " + nbc(r.nb) + "' data-l='Funds buying'>" + pp(r.nb) + "</td><td class='num' data-l='Started / sold out'>" + moves(r) + "</td><td class='num' data-l='Owned by big funds'>" + pp(r.own) + "</td><td data-l='Retail'>" + tag(RET, r.retail) + "</td></tr>";
    }
    function board() {
      var rows = filter(D.board, mode, q), shown = rows.slice(0, LIMIT);
      $("wb-board").innerHTML = HEAD + "<tbody>" + bench() + shown.map(row).join("") + "</tbody>";
      $("wb-more").textContent = rows.length > LIMIT ? "Showing the " + LIMIT + " largest of " + rows.length + "; type a ticker to find any other." : rows.length + " companies. Only funds that filed both times are compared. Funds buying: of those that changed their holding, the share that started or added. Owned can pass 100% because lent shares are reported twice.";
    }
    function etfs() {
      $("wb-etfs").innerHTML = "<thead><tr><th>Fund</th><th class='num'>Big funds holding it</th><th class='num'>Holders on a year</th><th class='num'>Funds buying, last quarter</th><th class='num'>Started / sold out</th><th class='num'>Puts, share of options</th><th>Retail</th></tr></thead><tbody>" + (D.etfs || []).slice(0, 40).map(function (r) {
        return "<tr data-t='" + esc(r.t) + "' data-r='1' class='" + (r.t === "SPY" ? "bench " : "") + (r.held ? "held" : "") + "'><td class='nm'><b>" + esc(r.t) + "</b><small>" + esc(r.name || "") + "</small></td><td class='num' data-l='Big funds holding it'>" + pp(r.h) + "</td><td class='num " + (r.fy > 0 ? "pos" : r.fy < 0 ? "neg" : "") + "' data-l='On a year'>" + pc(r.fy) + "</td><td class='num " + nbc(r.nb) + "' data-l='Funds buying'>" + pp(r.nb) + "</td><td class='num' data-l='Started / sold out'>" + moves(r) + "</td><td class='num' data-l='Puts'>" + pp(r.put) + "</td><td data-l='Retail'>" + tag(RET, r.retail) + "</td></tr>";
      }).join("") + "</tbody>";
    }
    function lastQ() {
      var f = (O.funds || [])[(O.funds || []).length - 1]; if (!f || !f[4]) return "";
      var m = f[4]; return "<p class='wb-line'>In the quarter to " + esc(f[0]) + ", " + m[0] + " funds started a position, " + m[2] + " added, " + m[3] + " trimmed and " + m[1] + " sold out.</p>";
    }
    function one() {
      if (!O) { $("wb-one").innerHTML = "<p class='wb-line'>Tap a company in the list.</p>"; return; }
      var b = barSvg(O.insiders, wide("wb-ins"), 200), l = lineSvg([{ c: "#38bdf8", p: (O.funds || []).map(function (r) { return [r[0], r[1]]; }) }], wide("wb-ins"), 220, function (v) { return pp(v, 1); });
      $("wb-one").innerHTML = "<h3>" + esc(O.t + " \u00b7 " + (O.name || "")) + "</h3>" + (b ? "<p class='wb-key'><i class='g'></i>insiders buying<i class='r'></i>insiders selling, people per month</p>" + b : "<p class='wb-line'>No insider trades on the open market on record.</p>") + (l ? "<p class='wb-key'><i class='b'></i>share of all big funds that hold it</p>" + l + lastQ() : "<p class='wb-line'>Too few quarters of fund holders.</p>");
    }
    function pick(t) {
      sel = t; board();
      getJSON("/data/who-buys/s/" + encodeURIComponent(t) + ".json").then(function (o) { O = o; one(); }).catch(function () { O = null; $("wb-one").innerHTML = "<p class='wb-line'>Could not read " + esc(t) + ".</p>"; });
    }
    function record() {
      var R = D.record || {};
      $("wb-rec").innerHTML = "<thead><tr><th>Rule</th><th class='num'>2011 on, after costs</th><th class='num'>The field</th><th class='num'>t</th><th class='num'>Worst fall</th><th>Verdict</th></tr></thead><tbody>" + ["cluster", "cluster_all", "arriving", "leaving", "both"].map(function (k) {
        var r = R[k], L = r && r.late; if (!L) return "";
        return "<tr data-k='" + k + "'><td class='nm'><b>" + esc(r.name) + "</b><small>" + esc(r.note) + "; about " + r.avg_picks + " names a month</small></td><td class='num' data-l='After costs'>" + esc(pc(L.net_ann)) + " a year</td><td class='num' data-l='The field'>" + esc(pc(L.base_ann)) + "</td><td class='num' data-l='t'>" + esc(L.t == null ? "\u2014" : L.t) + "</td><td class='num' data-l='Worst fall'>" + esc(pc(L.net_worst)) + " vs " + esc(pc(L.base_worst)) + "</td><td data-l='Verdict'><span class='wb-v " + esc(r.verdict) + "'>" + esc(r.label) + "</span></td></tr>";
      }).join("") + "</tbody>";
      $("wb-rsay").textContent = "A rule passes only with a t of 3 on its whole record and 2 from 2011 on, after costs. Big-fund rules start in 2014, insider rules in 2008.";
      var T = D.timing || {};
      function cell(x) { return x ? pc(x[0]) + " (up " + pp(x[1]) + ")" : "\u2014"; }
      $("wb-time").innerHTML = "<thead><tr><th>Reading</th><th class='num'>Months</th><th class='num'>Separate times</th><th class='num'>3 months later</th><th class='num'>6 months</th><th class='num'>12 months</th></tr></thead><tbody>" + [["insiders", "S&P 500 insiders"], ["insiders_all", "All insiders"]].map(function (g) {
        return [["high", "buying most"], ["low", "buying least"], ["any", "any month"]].map(function (k) { var x = (T[g[0]] || {})[k[0]]; return x ? "<tr><td class='nm'><b>" + esc(g[1]) + ", " + k[1] + "</b></td><td class='num' data-l='Months'>" + x.n + "</td><td class='num' data-l='Separate times'>" + (k[0] === "any" ? "\u2014" : x.episodes) + "</td><td class='num' data-l='3 months'>" + cell(x.m3) + "</td><td class='num' data-l='6 months'>" + cell(x.m6) + "</td><td class='num' data-l='12 months'>" + cell(x.m12) + "</td></tr>" : ""; }).join("");
      }).join("") + "</tbody>";
    }
    doc.addEventListener("click", function (e) {
      var t = e.target.closest ? e.target.closest("[data-f],[data-iy],[data-fy],[data-fk],#wb-board tr[data-t],#wb-etfs tr[data-t]") : null;
      if (!t || !D) return;
      if (t.hasAttribute("data-f")) { mode = t.getAttribute("data-f"); q = ""; chips(); board(); }
      else if (t.hasAttribute("data-iy")) { iy = t.getAttribute("data-iy") === "1"; charts(); }
      else if (t.hasAttribute("data-fy")) { fy = t.getAttribute("data-fy") === "1"; charts(); }
      else if (t.hasAttribute("data-fk")) { fk = +t.getAttribute("data-fk"); charts(); }
      else if (t.getAttribute("data-t") !== "S&P 500") { pick(t.getAttribute("data-t")); var s = $("s-one"); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: "smooth", block: "start" }); }
    });
    var rz = 0, rw = win.innerWidth;
    if (win.addEventListener) win.addEventListener("resize", function () { if (!D || win.innerWidth === rw) return; rw = win.innerWidth; win.clearTimeout(rz); rz = win.setTimeout(function () { charts(); one(); }, 200); });
    doc.addEventListener("input", function (e) { if (e.target && e.target.id === "wb-q" && D) { q = e.target.value; board(); } });
    getJSON("/data/who-buys.json").then(function (d) {
      D = d;
      if (!d || !d.board || !d.board.length) { $("wb-status").textContent = "The first reading is not published yet."; return; }
      $("wb-status").innerHTML = "<b>" + d.board.length + " companies</b> \u00b7 insider trades read " + esc(String(d.generated_at).slice(0, 10)) + ", fund holdings at " + esc((d.now || {}).quarter) + " \u00b7 " + ((d.counts || {}).months || 0) + " months of insiders, " + ((d.counts || {}).quarters || 0) + " quarters of funds";
      doc.body.setAttribute("data-wb-ready", "1");
      if (!filter(d.board, mode, "").length) mode = "insiders";
      tiles(); chips(); board(); etfs(); record(); one(); charts();
      var f = filter(d.board, mode, "")[0] || d.board[0];
      pick(f.t);
    }).catch(function (e) { $("wb-status").textContent = "Could not read who is buying (" + e.message + ")."; });
    getJSON("/data/who-buys/history.json").then(function (h) { H = h; charts(); }).catch(function () { $("wb-ins").innerHTML = "<p class='wb-line'>The history could not be read.</p>"; });
  }
  var api = { VERSION: VERSION, mount: mount, filter: filter, lineSvg: lineSvg, barSvg: barSvg, tag: tag };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHWhoBuys = api;
})(typeof window !== "undefined" ? window : globalThis);
