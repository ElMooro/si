/* jh-debt-due.js 1.0.0 (2026-12-23) - debt due within a year against cash and a year of operating cash (Bloomberg's DDIS, read
 * as a fund's risk officer reads it).
 *
 * Khalid, 2026-12-23 16:53 UTC: "Also keep adding features and tools and data from bloomberg that my system don't have".
 * Reads data/debt-due.json (justhodl-debt-due: board, the S&P 500 as a whole, the tested record) and data/debt-due/history.json
 * (members squeezed each month since 2010, as filed at the time). S&P 500 first, then the most squeezed. */
(function (root) {
  "use strict";
  var VERSION = "1.1.0";
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function num(x) { return typeof x === "number" && isFinite(x); }
  function pc(x, nd) { if (!num(x)) return "\u2014"; var v = Math.abs(x * 100).toFixed(nd == null ? 1 : nd); return (+v === 0 ? "" : x > 0 ? "+" : "\u2212") + v + "%"; }
  function pp(x, nd) { if (!num(x)) return "\u2014"; return (x * 100).toFixed(nd == null ? 1 : nd) + "%"; }
  function usd(x) { if (!num(x)) return "\u2014"; var a = Math.abs(x), s = x < 0 ? "\u2212" : ""; return s + "$" + (a >= 1e12 ? (a / 1e12).toFixed(2) + "T" : a >= 1e9 ? (a / 1e9).toFixed(a >= 1e11 ? 0 : 1) + "B" : a >= 1e6 ? (a / 1e6).toFixed(0) + "M" : a.toFixed(0)); }
  function cov(x) { return num(x) ? (x >= 100 ? "100+" : x.toFixed(x < 10 ? 2 : 1)) + "\u00d7" : "no debt due"; }
  function status(r) { return r.squeeze ? "squeeze" : r.tight ? "tight" : "ok"; }
  var WORD = { squeeze: "Must borrow again", tight: "Tight", ok: "Covered" };

  /* ---------------------------------------------------------------- pure helpers (tested) */
  function filter(board, mode, q) {
    q = (q || "").toUpperCase().trim();
    return (board || []).filter(function (r) {
      if (q) return r.t.indexOf(q) === 0 || String(r.name || "").toUpperCase().indexOf(q) >= 0;
      if (mode === "squeeze") return r.squeeze;
      if (mode === "tight") return r.tight;
      if (mode === "held") return r.held;
      if (mode === "sp500") return r.sp500;
      return true;
    });
  }
  function bySector(board) {
    var o = {};
    (board || []).forEach(function (r) { if (!r.sp500) return; var s = r.sector || "Other"; var x = o[s] || (o[s] = { n: 0, sq: 0, tight: 0 }); x.n++; if (r.squeeze) x.sq++; if (r.tight) x.tight++; });
    return Object.keys(o).map(function (k) { return { sector: k, n: o[k].n, sq: o[k].sq, tight: o[k].tight, share: o[k].sq / o[k].n, tshare: o[k].tight / o[k].n }; })
      .sort(function (a, b) { return b.share - a.share || b.tshare - a.tshare; });
  }
  function histSvg(rows, mode, w, h) {
    var k = mode === "yoy" ? 6 : mode === "cover" ? 5 : 4;
    var pts = (rows || []).filter(function (r) { return num(r[k]); });
    if (pts.length < 12) return "";
    var v = pts.map(function (r) { return r[k]; }), lo = Math.min.apply(null, v), hi = Math.max.apply(null, v);
    if (mode !== "cover") { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (hi === lo) hi = lo + 1;
    var L = 56, R = 10, T = 10, B = 26, n = pts.length;
    function X(i) { return L + i * (w - L - R) / (n - 1); }
    function Y(x) { return T + (hi - x) / (hi - lo) * (h - T - B); }
    var s = "<svg viewBox='0 0 " + w + " " + h + "' preserveAspectRatio='none'>";
    for (var g = 0; g <= 4; g++) { var x = lo + (hi - lo) * g / 4, y = Y(x); s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + y.toFixed(1) + "' y2='" + y.toFixed(1) + "' stroke='#1c1c1c'/><text x='" + (L - 6) + "' y='" + (y + 3).toFixed(1) + "' text-anchor='end'>" + esc(mode === "cover" ? x.toFixed(2) + "\u00d7" : mode === "yoy" ? pc(x) : pp(x)) + "</text>"; }
    if (mode === "yoy") s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#555'/>";
    pts.forEach(function (r, i) { if (r[0].slice(5) === "01") s += "<text x='" + X(i).toFixed(1) + "' y='" + (h - 8) + "' text-anchor='middle'>" + r[0].slice(0, 4) + "</text>"; });
    s += "<polyline fill='none' stroke='" + (mode === "cover" ? "#38bdf8" : "#ef4444") + "' stroke-width='1.6' points='" + pts.map(function (r, i) { return X(i).toFixed(1) + "," + Y(r[k]).toFixed(1); }).join(" ") + "'/>";
    return s + "</svg>";
  }

  /* ---------------------------------------------------------------- page */
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var D = null, H = null, mode = "squeeze", q = "", hmode = "share", LIMIT = 150;
    function getJSON(u) { return win.fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    function rowHtml(r, bench) {
      var c = r.cover, w = num(c) ? Math.min(60, c / 3 * 60) : 60, st = bench ? (r.cover < 1 ? "squeeze" : r.cover < 1.5 ? "tight" : "ok") : status(r);
      return "<tr data-t='" + esc(bench ? "S&P 500" : r.t) + "' class='" + (bench ? "bench" : r.held ? "held" : "") + "'><td class='nm'><b>" + esc(bench ? "S&P 500 as a whole" : r.t) + "</b><small>" + esc(bench ? r.n + " companies outside finance" : (r.name || "") + (r.sector ? " \u00b7 " + r.sector : "") + (r.held ? " \u00b7 you hold it" : "")) + "</small></td>" +
        "<td class='num' data-l='Due within a year'>" + esc(usd(r.due)) + "</td><td class='num' data-l='Cash and a year of operating cash'>" + esc(usd(r.have)) + "</td>" +
        "<td class='num' data-l='Cover'>" + esc(cov(c)) + "<span class='dd-bar' style='width:" + w.toFixed(0) + "px;background:" + (st === "squeeze" ? "#ef4444" : st === "tight" ? "#a16207" : "#22c55e") + "'></span></td>" +
        "<td class='num' data-l='Interest cover'>" + esc(bench ? "" : num(r.interest_cover) ? r.interest_cover.toFixed(1) + "\u00d7" : "\u2014") + "</td>" +
        "<td class='num' data-l='Due as share of market value'>" + esc(bench ? "" : pp(r.due_pct_mcap)) + "</td>" +
        "<td data-l='Status'><span class='dd-flag " + st + "'>" + WORD[st] + "</span>" + (r.as_of_quarter ? " <small class='dd-v'>quarter to " + esc(r.as_of_quarter) + "</small>" : "") + "</td></tr>";
    }
    var HEAD = "<thead><tr><th>Company</th><th class='num'>Due within a year</th><th class='num'>Cash + a year of operating cash</th><th class='num'>Cover</th><th class='num'>Interest cover</th><th class='num'>Due / market value</th><th>Status</th></tr></thead>";
    function tiles() {
      var a = D.sp500 || {}, held = D.board.filter(function (r) { return r.held; }), hs = held.filter(function (r) { return r.squeeze; });
      var rec = (D.record || {}).avoid;
      var t = [["S&P 500 cover", cov(a.cover), usd(a.have) + " against " + usd(a.due) + " due", a.cover >= 1.5 ? "pos" : "warn"],
        ["Must borrow again", a.squeeze + " of " + a.n, "S&P 500 companies below 1", "neg"],
        ["Tight", a.tight + " of " + a.n, "below 1.5, including the squeezed", "warn"],
        ["Your holdings", held.length ? (hs.length ? hs.length + " squeezed" : "None squeezed") : "\u2014", held.length ? held.length + " companies read" : "no companies in the list", hs.length ? "neg" : "pos"]];
      $("dd-tiles").innerHTML = t.map(function (x) { return "<div class='dd-tile'><span class='lbl'>" + esc(x[0]) + "</span><span class='big " + x[3] + "'>" + esc(x[1]) + "</span><span class='say'>" + esc(x[2]) + "</span></div>"; }).join("");
      $("dd-say").innerHTML = rec ? ("The tested rule, leave the squeezed names out: <b>" + esc(rec.label) + "</b>. " + esc(rec.words)) : "";
    }
    function held() {
      var h = D.board.filter(function (r) { return r.held; });
      $("dd-held").innerHTML = h.length ? HEAD + "<tbody>" + h.map(function (r) { return rowHtml(r); }).join("") + "</tbody>" : "<tbody><tr><td>None of your holdings files company accounts (coins, funds and T-bills have no debt schedule).</td></tr></tbody>";
    }
    function chips() {
      $("dd-chips").innerHTML = [["squeeze", "Must borrow again"], ["tight", "Tight"], ["sp500", "All S&P 500"], ["all", "All read"], ["held", "Your holdings"]].map(function (c) { return "<button type='button' data-f='" + c[0] + "' class='" + (c[0] === mode && !q ? "on" : "") + "'>" + c[1] + "</button>"; }).join("") +
        "<input class='dd-search' id='dd-q' placeholder='Find ticker' value='" + esc(q) + "'>";
    }
    function board() {
      var rows = filter(D.board, mode, q), shown = rows.slice(0, LIMIT);
      $("dd-board").innerHTML = HEAD + "<tbody>" + rowHtml(D.sp500, true) + shown.map(function (r) { return rowHtml(r); }).join("") + "</tbody>";
      $("dd-more").textContent = rows.length > LIMIT ? "Showing " + LIMIT + " of " + rows.length + "; type a ticker to find any other." : rows.length + " companies.";
    }
    function sectors() {
      $("dd-sectors").innerHTML = bySector(D.board).map(function (s) { return "<div class='dd-sec'><span>" + esc(s.sector) + " <small class='dd-v'>(" + s.n + ")</small></span><span class='b'><i class='t' style='width:" + (s.tshare * 100).toFixed(1) + "%'></i><i style='width:" + (s.share * 100).toFixed(1) + "%'></i></span><span class='num'>" + pp(s.share, 0) + "</span></div>"; }).join("");
    }
    function hist() {
      $("dd-hchips").innerHTML = [["share", "Share squeezed"], ["cover", "Index cover"], ["yoy", "Change on a year"]].map(function (m) { return "<button type='button' data-m='" + m[0] + "' class='" + (m[0] === hmode ? "on" : "") + "'>" + m[1] + "</button>"; }).join("");
      var rows = (H && H.months) || [];
      $("dd-hist").innerHTML = histSvg(rows, hmode, 1000, 300) || "<p class='dd-line'>The history is not published yet.</p>";
      var v = rows.filter(function (r) { return num(r[4]); });
      if (v.length) { var hiR = v.reduce(function (a, b) { return b[4] > a[4] ? b : a; }); $("dd-hsay").innerHTML = v.length + " months from " + esc(v[0][0]) + ". Highest share squeezed: <b>" + pp(hiR[4]) + "</b> in " + esc(hiR[0]) + "; latest " + pp(v[v.length - 1][4]) + "."; }
    }
    function record() {
      var R = D.record || {};
      function row(k, nm, rec) {
        if (!rec || !rec.late) return "";
        var L = rec.late;
        return "<tr data-k='" + k + "'><td class='nm'><b>" + esc(nm) + "</b><small>" + esc(rec.note || "") + "</small></td><td class='num' data-l='2011 on, after costs'>" + esc(pc(L.net_ann)) + " a year</td><td class='num' data-l='Every member'>" + esc(pc(L.base_ann)) + "</td><td class='num' data-l='t'>" + esc(L.t == null ? "\u2014" : L.t) + "</td><td class='num' data-l='Worst fall'>" + esc(pc(L.net_worst)) + " vs " + esc(pc(L.base_worst)) + "</td><td data-l='Verdict'><span class='dd-v " + esc(rec.verdict) + "'>" + esc(rec.label) + "</span>" + (rec.cuts_risk ? " <span class='dd-v pass'>cuts risk</span>" : "") + "</td></tr>";
      }
      $("dd-rec").innerHTML = "<thead><tr><th>Rule</th><th class='num'>2011 on, after costs</th><th class='num'>Every member</th><th class='num'>t</th><th class='num'>Worst fall</th><th>Verdict</th></tr></thead><tbody>" + row("avoid", "Leave the squeezed out", R.avoid) + row("squeezed", "The squeezed alone", R.squeezed) + row("avoid_credit", "Leave them out only while credit spreads widen", R.avoid_credit) + row("squeezed_credit", "The squeezed alone while credit spreads widen", R.squeezed_credit) + "</tbody>";
      $("dd-rsay").innerHTML = R.avoid ? (esc(R.avoid.words) + (num(R.squeezed_lag_m) ? " The squeezed names did " + esc(pc(R.squeezed_lag_m, 2)) + " a month against every member on average, and beat them in " + pp(R.squeezed_beat_share, 0) + " of months." : "")) : "The record is not published yet."
      if (R.avoid_credit) $("dd-rsay").innerHTML += " The rows on credit spreads test one idea of ours: a squeeze only hurts while Baa credit spreads sit above their own past year (they " + (R.credit_wide_now ? "do" : "do not") + " today). " + esc(R.avoid_credit.words);
    }
    doc.addEventListener("click", function (e) {
      var t = e.target.closest ? e.target.closest("[data-f],[data-m]") : null;
      if (!t || !D) return;
      if (t.hasAttribute("data-f")) { mode = t.getAttribute("data-f"); q = ""; chips(); board(); }
      else { hmode = t.getAttribute("data-m"); hist(); }
    });
    doc.addEventListener("input", function (e) { if (e.target && e.target.id === "dd-q" && D) { q = e.target.value; board(); } });
    getJSON("/data/debt-due.json").then(function (d) {
      D = d;
      if (!d || !d.board || !d.board.length) { $("dd-status").textContent = "The debt-due desk is not published yet."; return; }
      $("dd-status").innerHTML = "<b>" + d.board.length + " companies</b> read from their own SEC filings \u00b7 updated " + esc(String(d.generated_at).slice(0, 10)) + " \u00b7 the test covers " + ((d.counts || {}).test_months || 0) + " months";
      doc.body.setAttribute("data-dd-ready", "1");
      tiles(); held(); chips(); board(); sectors(); record();
    }).catch(function (e) { $("dd-status").textContent = "Could not read the debt-due desk (" + e.message + ")."; });
    getJSON("/data/debt-due/history.json").then(function (h) { H = h; hist(); }).catch(function () { $("dd-hist").innerHTML = "<p class='dd-line'>The history could not be read.</p>"; });
  }
  var api = { VERSION: VERSION, mount: mount, filter: filter, bySector: bySector, histSvg: histSvg };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHDebtDue = api;
})(typeof window !== "undefined" ? window : globalThis);
