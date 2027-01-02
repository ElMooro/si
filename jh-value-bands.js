/* jh-value-bands.js 1.0.0 (2026-12-23) - each S&P 500 company's multiples against its own ten years (Bloomberg's valuation
 * history with bands), the index as one company, and the tested record.
 *
 * Khalid, 2026-12-23 16:53 UTC: "Also keep adding features and tools and data from bloomberg that my system don't have".
 * Reads data/value-bands.json, data/value-bands/sp500.json and data/value-bands/s/<T>.json (justhodl-value-bands).
 * S&P 500 first, then the cheapest against its own past. */
(function (root) {
  "use strict";
  var VERSION = "1.0.0";
  var MN = { pe: "Price to earnings", ps: "Price to sales", pfcf: "Price to free cash flow" };
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"']/g, function (c) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]; }); }
  function num(x) { return typeof x === "number" && isFinite(x); }
  function pc(x, nd) { if (!num(x)) return "\u2014"; var v = Math.abs(x * 100).toFixed(nd == null ? 1 : nd); return (+v === 0 ? "" : x > 0 ? "+" : "\u2212") + v + "%"; }
  function pp(x) { return num(x) ? Math.round(x * 100) + "%" : "\u2014"; }
  function mx(x) { return num(x) ? (x >= 100 ? x.toFixed(0) : x.toFixed(1)) + "\u00d7" : "\u2014"; }

  /* ---------------------------------------------------------------- pure helpers (tested) */
  function filter(board, mode, q) {
    q = (q || "").toUpperCase().trim();
    return (board || []).filter(function (r) {
      if (q) return r.t.indexOf(q) === 0 || String(r.name || "").toUpperCase().indexOf(q) >= 0;
      if (mode === "cheap") return r.st.avg <= 0.2;
      if (mode === "dear") return r.st.avg >= 0.8;
      if (mode === "held") return r.held;
      return true;
    });
  }
  function quantiles(vals, ps) {
    var xs = vals.filter(num).slice().sort(function (a, b) { return a - b; });
    if (!xs.length) return null;
    return ps.map(function (p) { return xs[Math.min(xs.length - 1, Math.round(p * (xs.length - 1)))]; });
  }
  /* a multiple month by month with its rolling ten-year 20/50/80 lines (or its change on a year) */
  function bandSvg(rows, k, w, h, yoy) {
    var pts = (rows || []).filter(function (r) { return num(r[k]); });
    if (pts.length < 24) return "";
    var vals = pts.map(function (r, i) {
      if (yoy) { var y = i >= 12 ? pts[i - 12] : null; return y && y[k] ? r[k] / y[k] - 1 : null; }
      return r[k];
    });
    var bnd = yoy ? null : pts.map(function (r, i) { return i >= 36 ? quantiles(vals.slice(Math.max(0, i - 120), i), [0.2, 0.5, 0.8]) : null; });
    var all = vals.filter(num).slice().sort(function (a, b) { return a - b; });
    var lo = all[Math.floor(all.length * 0.01)], hi = all[Math.ceil(all.length * 0.99) - 1];
    if (yoy) { lo = Math.min(lo, 0); hi = Math.max(hi, 0); }
    if (hi === lo) hi = lo + 1;
    var L = 52, R = 10, T = 10, B = 24, n = pts.length;
    function X(i) { return L + i * (w - L - R) / (n - 1); }
    function Y(v) { v = Math.max(lo, Math.min(hi, v)); return T + (hi - v) / (hi - lo) * (h - T - B); }
    var s = "<svg viewBox='0 0 " + w + " " + h + "' preserveAspectRatio='none'>";
    for (var g = 0; g <= 4; g++) { var v = lo + (hi - lo) * g / 4, y = Y(v); s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + y.toFixed(1) + "' y2='" + y.toFixed(1) + "' stroke='#1c1c1c'/><text x='" + (L - 6) + "' y='" + (y + 3).toFixed(1) + "' text-anchor='end'>" + esc(yoy ? pc(v, 0) : mx(v)) + "</text>"; }
    if (yoy) s += "<line x1='" + L + "' x2='" + (w - R) + "' y1='" + Y(0).toFixed(1) + "' y2='" + Y(0).toFixed(1) + "' stroke='#555'/>";
    pts.forEach(function (r, i) { if (r[0].slice(5, 7) === "01" && +r[0].slice(0, 4) % 2 === 0) s += "<text x='" + X(i).toFixed(1) + "' y='" + (h - 7) + "' text-anchor='middle'>" + r[0].slice(0, 4) + "</text>"; });
    if (bnd) [0, 1, 2].forEach(function (j) {
      var seg = []; bnd.forEach(function (b, i) { if (b) seg.push(X(i).toFixed(1) + "," + Y(b[j]).toFixed(1)); });
      if (seg.length > 1) s += "<polyline fill='none' stroke='" + (j === 1 ? "#8c8c8c" : "#4b4b4b") + "' stroke-dasharray='" + (j === 1 ? "5 3" : "2 3") + "' stroke-width='1.2' points='" + seg.join(" ") + "'/>";
    });
    var line = []; vals.forEach(function (v, i) { if (num(v)) line.push(X(i).toFixed(1) + "," + Y(v).toFixed(1)); });
    s += "<polyline class='now' fill='none' stroke='#F0B429' stroke-width='1.8' points='" + line.join(" ") + "'/>";
    return s + "</svg>";
  }

  /* ---------------------------------------------------------------- page */
  function mount(win) {
    var doc = win.document, $ = function (id) { return doc.getElementById(id); };
    var D = null, I = null, O = null, mode = "cheap", q = "", ik = "pe", iyoy = false, ok = "pe", sel = null, LIMIT = 150;
    function getJSON(u) { return win.fetch(u, { cache: "no-cache" }).then(function (r) { if (!r.ok) throw new Error(r.status); return r.json(); }); }
    function stBar(v) { return num(v) ? "<span class='vb-st'><i style='left:" + Math.max(0, Math.min(67, v * 67)).toFixed(0) + "px'></i></span>" : ""; }
    function tiles() {
      var s = D.sp500 || {}, n = s.now || {}, st = s.standing || {}, c = D.counts || {}, rec = (D.record || {}).cheap;
      var t = [["S&P 500 price to earnings", mx(n.pe), "dearer than " + pp(st.pe) + " of its last ten years", st.pe >= 0.8 ? "neg" : st.pe <= 0.2 ? "pos" : "warn"],
        ["S&P 500 price to sales", mx(n.ps), "dearer than " + pp(st.ps) + " of its last ten years", st.ps >= 0.8 ? "neg" : "warn"],
        ["Cheap against their own past", (c.cheap || 0) + " of " + (c.companies || 0), "in the cheapest fifth of their own range", "pos"],
        ["Dear against their own past", (c.dear || 0) + " of " + (c.companies || 0), "in the dearest fifth", "neg"]];
      $("vb-tiles").innerHTML = t.map(function (x) { return "<div class='vb-tile'><span class='lbl'>" + esc(x[0]) + "</span><span class='big " + x[3] + "'>" + esc(x[1]) + "</span><span class='say'>" + esc(x[2]) + "</span></div>"; }).join("");
      $("vb-say").innerHTML = rec ? "The tested rule, hold the members cheapest against their own past: <b>" + esc(rec.label) + "</b>. " + esc(rec.words) : "";
    }
    function index() {
      $("vb-ichips").innerHTML = ["pe", "ps", "pfcf"].map(function (k) { return "<button type='button' data-ik='" + k + "' class='" + (k === ik ? "on" : "") + "'>" + MN[k] + "</button>"; }).join("") +
        "<span style='width:14px'></span><button type='button' data-iy='0' class='" + (!iyoy ? "on" : "") + "'>Level</button><button type='button' data-iy='1' class='" + (iyoy ? "on" : "") + "'>Change on a year</button>";
      var rows = (I && I.months) || [];
      var shaped = rows.map(function (r) { var o = [r[0]]; o.pe = r[1]; o.ps = r[2]; o.pfcf = r[3]; return o; });
      $("vb-index").innerHTML = bandSvg(shaped, ik, 1000, 300, iyoy) || "<p class='vb-line'>The index history is not published yet.</p>";
      var last = shaped[shaped.length - 1];
      $("vb-isay").innerHTML = last ? (esc(MN[ik]) + " " + mx(last[ik]) + " at the end of " + esc(last[0]) + ", from " + (rows[rows.length - 1][4] || "") + " members with filings.") : "";
    }
    function chips() {
      $("vb-chips").innerHTML = [["cheap", "Cheap against own past"], ["dear", "Dear against own past"], ["all", "All"], ["held", "Your holdings"]].map(function (c) { return "<button type='button' data-f='" + c[0] + "' class='" + (c[0] === mode && !q ? "on" : "") + "'>" + c[1] + "</button>"; }).join("") +
        "<input class='vb-search' id='vb-q' placeholder='Find ticker' value='" + esc(q) + "'>";
    }
    var HEAD = "<thead><tr><th>Company</th><th class='num'>P/E</th><th class='num'>P/S</th><th class='num'>P/FCF</th><th class='num'>Against its own ten years</th><th class='num'>P/E ten-year middle</th></tr></thead>";
    function row(r, bench) {
      if (bench) { var s = D.sp500 || {}, n = s.now || {}, st = s.standing || {};
        return "<tr data-t='S&P 500' class='bench'><td class='nm'><b>S&amp;P 500 as one company</b><small>members outside finance</small></td><td class='num' data-l='P/E'>" + mx(n.pe) + "</td><td class='num' data-l='P/S'>" + mx(n.ps) + "</td><td class='num' data-l='P/FCF'>" + mx(n.pfcf) + "</td><td class='num' data-l='Against its own ten years'>" + pp(st.avg) + stBar(st.avg) + "</td><td class='num' data-l='P/E middle'>" + mx(((s.bands || {}).pe || {}).p50) + "</td></tr>"; }
      return "<tr data-t='" + esc(r.t) + "' class='" + (r.t === sel ? "sel " : "") + (r.held ? "held" : "") + "'><td class='nm'><b>" + esc(r.t) + "</b><small>" + esc((r.name || "") + (r.sector ? " \u00b7 " + r.sector : "") + (r.held ? " \u00b7 you hold it" : "")) + "</small></td>" +
        "<td class='num' data-l='P/E'>" + mx(r.pe) + "</td><td class='num' data-l='P/S'>" + mx(r.ps) + "</td><td class='num' data-l='P/FCF'>" + mx(r.pfcf) + "</td>" +
        "<td class='num " + (r.st.avg <= 0.2 ? "pos" : r.st.avg >= 0.8 ? "neg" : "") + "' data-l='Against its own ten years'>" + pp(r.st.avg) + stBar(r.st.avg) + "</td><td class='num' data-l='P/E middle'>" + mx((r.pe_band || {}).p50) + "</td></tr>";
    }
    function board() {
      var rows = filter(D.board, mode, q), shown = rows.slice(0, LIMIT);
      $("vb-board").innerHTML = HEAD + "<tbody>" + row(null, true) + shown.map(function (r) { return row(r); }).join("") + "</tbody>";
      $("vb-more").textContent = rows.length > LIMIT ? "Showing " + LIMIT + " of " + rows.length + "; type a ticker to find any other." : rows.length + " companies.";
    }
    function one() {
      $("vb-ochips").innerHTML = ["pe", "ps", "pfcf"].map(function (k) { return "<button type='button' data-ok='" + k + "' class='" + (k === ok ? "on" : "") + "'>" + MN[k] + "</button>"; }).join("");
      if (!O) { $("vb-one").innerHTML = "<p class='vb-line'>Tap a company in the list.</p>"; return; }
      var shaped = (O.months || []).map(function (r) { var o = [r[0]]; o.pe = r[1]; o.ps = r[2]; o.pfcf = r[3]; return o; });
      var b = (O.bands || {})[ok] || {};
      $("vb-one").innerHTML = "<h3>" + esc(O.t + " \u00b7 " + (O.name || "")) + "</h3>" + (bandSvg(shaped, ok, 1000, 280, false) || "<p class='vb-line'>Too few months of this multiple (it needs three years of positive figures).</p>") +
        "<p class='vb-line'>Now " + mx((O.now || {})[ok]) + "; ten-year 20th " + mx(b.p20) + ", middle " + mx(b.p50) + ", 80th " + mx(b.p80) + ", low " + mx(b.low) + ", high " + mx(b.high) + ".</p>";
    }
    function pick(t) {
      sel = t; board();
      getJSON("/data/value-bands/s/" + encodeURIComponent(t) + ".json").then(function (o) { O = o; one(); }).catch(function () { O = null; $("vb-one").innerHTML = "<p class='vb-line'>Could not read " + esc(t) + ".</p>"; });
    }
    function record() {
      var R = D.record || {};
      function r1(k, nm, rec) {
        if (!rec || !rec.late) return "";
        var L = rec.late;
        return "<tr data-k='" + k + "'><td class='nm'><b>" + esc(nm) + "</b><small>" + esc(rec.note || "") + "</small></td><td class='num' data-l='2011 on, after costs'>" + esc(pc(L.net_ann)) + " a year</td><td class='num' data-l='Every member'>" + esc(pc(L.base_ann)) + "</td><td class='num' data-l='t'>" + esc(L.t == null ? "\u2014" : L.t) + "</td><td class='num' data-l='Worst fall'>" + esc(pc(L.net_worst)) + " vs " + esc(pc(L.base_worst)) + "</td><td data-l='Verdict'><span class='vb-v " + esc(rec.verdict) + "'>" + esc(rec.label) + "</span>" + (rec.cuts_risk ? " <span class='vb-v pass'>cuts risk</span>" : "") + "</td></tr>";
      }
      $("vb-rec").innerHTML = "<thead><tr><th>Rule</th><th class='num'>2011 on, after costs</th><th class='num'>Every member</th><th class='num'>t</th><th class='num'>Worst fall</th><th>Verdict</th></tr></thead><tbody>" + r1("cheap", "Cheapest fifth against own past", R.cheap) + r1("dear", "Dearest fifth against own past", R.dear) + "</tbody>";
      $("vb-rsay").innerHTML = R.cheap ? esc(R.cheap.words) + (R.cheap_avg_n ? " About " + R.cheap_avg_n + " members qualified each month." : "") : "The record is not published yet.";
    }
    doc.addEventListener("click", function (e) {
      var t = e.target.closest ? e.target.closest("[data-f],[data-ik],[data-iy],[data-ok],#vb-board tr[data-t]") : null;
      if (!t || !D) return;
      if (t.hasAttribute("data-f")) { mode = t.getAttribute("data-f"); q = ""; chips(); board(); }
      else if (t.hasAttribute("data-ik")) { ik = t.getAttribute("data-ik"); index(); }
      else if (t.hasAttribute("data-iy")) { iyoy = t.getAttribute("data-iy") === "1"; index(); }
      else if (t.hasAttribute("data-ok")) { ok = t.getAttribute("data-ok"); one(); }
      else if (t.getAttribute("data-t") !== "S&P 500") { pick(t.getAttribute("data-t")); var s = $("s-one"); if (s && s.scrollIntoView) s.scrollIntoView({ behavior: "smooth", block: "start" }); }
    });
    doc.addEventListener("input", function (e) { if (e.target && e.target.id === "vb-q" && D) { q = e.target.value; board(); } });
    getJSON("/data/value-bands.json").then(function (d) {
      D = d;
      if (!d || !d.board || !d.board.length) { $("vb-status").textContent = "The valuation bands are not published yet."; return; }
      $("vb-status").innerHTML = "<b>" + d.board.length + " companies</b> read from their own SEC filings \u00b7 updated " + esc(String(d.generated_at).slice(0, 10)) + " \u00b7 the test covers " + ((d.counts || {}).test_months || 0) + " months";
      doc.body.setAttribute("data-vb-ready", "1");
      tiles(); chips(); board(); record(); one();
      if (d.board[0]) pick(d.board[0].t);
    }).catch(function (e) { $("vb-status").textContent = "Could not read the valuation bands (" + e.message + ")."; });
    getJSON("/data/value-bands/sp500.json").then(function (h) { I = h; index(); }).catch(function () { $("vb-index").innerHTML = "<p class='vb-line'>The index history could not be read.</p>"; });
  }
  var api = { VERSION: VERSION, mount: mount, filter: filter, quantiles: quantiles, bandSvg: bandSvg };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  root.JHValueBands = api;
})(typeof window !== "undefined" ? window : globalThis);
